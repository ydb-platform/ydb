#include "json_parser.h"
#include "parser_base.h"

#include <ydb/library/actors/core/log.h>

#include <contrib/libs/simdjson/include/simdjson.h>
#include <library/cpp/containers/absl/flat_hash_map.h>
#include <util/generic/scope.h>
#include <util/string/join.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/dom/json.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_string_util.h>
#include <yql/essentials/minikql/mkql_type_ops.h>

#include <sstream>

#define YDB_LOG_THIS_FILE_COMPONENT ::NKikimrServices::FQ_ROW_DISPATCHER

namespace NFq::NRowDispatcher {

namespace {

TStringBuf GetTypeName(const NKikimr::NMiniKQL::TType* type) {
    if (type->GetKind() == NKikimr::NMiniKQL::TTypeBase::EKind::Data) {
        if (auto maybeDataSlot = AS_TYPE(NKikimr::NMiniKQL::TDataType, type)->GetDataSlot()) {
            return NYql::NUdf::GetDataTypeInfo(*maybeDataSlot).Name;
        }
    }
    return type->GetKindAsStr();
}

static std::string JsonTypeToString(const simdjson::builtin::ondemand::json_type& json_type) {
    std::stringstream ss;
    ss << json_type;
    return std::move(ss).str();
}

#define CHECK_JSON_ERROR(value)               \
    const simdjson::error_code error = value; \
    if (Y_UNLIKELY(error))

// fragile:
// on slow-path, `consume` key in terms of simdjson (and hence should not be called twice); and returned `name` points to temporary simdjson storage, and may be invalidated by following simdjson:: calls
static simdjson::error_code ExtractJsonKey(simdjson::simdjson_result<simdjson::builtin::ondemand::field>& item, std::string_view& name) {
    {
        CHECK_JSON_ERROR(item.escaped_key().get(name)) {
            return error;
        }
    }
    if (name.find('\\') != std::string::npos) {
        CHECK_JSON_ERROR(item.unescaped_key().get(name)) {
            return error;
        }
    }
    return simdjson::error_code::SUCCESS;
}

template <typename T>
using TParserVector = TVector<T, NKikimr::NMiniKQL::TMKQLAllocator<T>>;
using TParserString = std::basic_string<char, std::char_traits<char>, NKikimr::NMiniKQL::TMKQLAllocator<char>>;

struct TJsonParserBuffer: public TNonCopyable {
    explicit TJsonParserBuffer(NKikimr::NMiniKQL::TScopedAlloc& alloc)
        : Alloc(alloc)
    {
    }

    ~TJsonParserBuffer() {
        with_lock(Alloc) {
            decltype(Values)().swap(Values);
            decltype(MessageOffsets)().swap(MessageOffsets);
            decltype(Offsets)().swap(Offsets);
        }
    }

    ui16 NumberValues = 0;
    bool Finished = false;
    TInstant CreationStartTime = TInstant::Now();
    TParserVector<ui64> Offsets = {};   // Offsets in topics (seqno).
    TParserVector<ui32> MessageOffsets = {};   // Message boundaries in Values; Finish() appends the final boundary.

    bool IsReady() const {
        return !Finished && NumberValues > 0;
    }

    size_t GetSize() const {
        return Values.size();
    }

    void Reserve(size_t size, size_t numberValues) {
        Values.reserve(size + simdjson::SIMDJSON_PADDING);
        MessageOffsets.reserve(numberValues + 1);
        Offsets.reserve(numberValues);
    }

    void AddRecord(const TMessageStreamRecord& record) {
        Y_ENSURE(!Finished, "Cannot add messages into finished buffer");

        const auto offset = record.Id.Offset;
        Y_ENSURE(Offsets.empty() || Offsets.back() <= offset, "JSON batch offsets must be nondecreasing");

        if (!record.Data) {
            ythrow TMessageStreamException(EMessageStreamStatus::Unsupported) << "PQ parser does not support null message payloads";
        }
        const auto& data = *record.Data;
        try {
            MessageOffsets.emplace_back(Values.size());
            Offsets.emplace_back(offset);
            Values.append(data.data(), data.size());
        } catch (...) {
            // Preserve already buffered messages if an allocation fails.
            MessageOffsets.resize(NumberValues);
            Offsets.resize(NumberValues);
            throw;
        }
        ++NumberValues;
    }

    std::pair<const char*, size_t> Finish() {
        Y_ENSURE(!Finished, "Cannot finish buffer twice");
        Finished = true;
        MessageOffsets.emplace_back(Values.size());
        Values.resize(Values.size() + simdjson::SIMDJSON_PADDING, ' ');
        return { Values.data(), Values.size() - simdjson::SIMDJSON_PADDING };
    }

    void Clear() {
        NumberValues = 0;
        Finished = false;
        CreationStartTime = TInstant::Now();
        Values.clear();
        Offsets.clear();
        MessageOffsets.clear();
    }

private:
    NKikimr::NMiniKQL::TScopedAlloc& Alloc;
    TParserString Values = {};
};

class TColumnParser: public TMoveOnly {
    friend class TSharedJsonProjection;
    template <typename K, typename V>
    using TColumnMap = THashMap<K, V, THash<K>, TEqualTo<K>, NKikimr::NMiniKQL::TMKQLAllocator<std::pair<const K, V>>>;
    using TMemberNames = TColumnMap<std::string_view, size_t>;
    using TStructMembers = TColumnMap<const NKikimr::NMiniKQL::TStructType*, TMemberNames>;

public:
    TParserString Name;
    TParserString TypeYson;

public:
    TStatus InitParser(const TString& name, const TString& typeYson, std::span<size_t> parsedRows, const NKikimr::NMiniKQL::TType* typeMkql,
        bool skipErrors, NKikimr::NMiniKQL::THolderFactory* holderFactory) {
        ClearParsedRows();
        StructMembers = TStructMembers();
        Name = TParserString(name.data(), name.size());
        TypeYson = TParserString(typeYson.data(), typeYson.size());
        IsOptional = false;
        SkipErrors = skipErrors;
        ParsedRows = parsedRows;
        ProjectionType = typeMkql;
        TypeMkql = nullptr;
        HolderFactory = holderFactory;
        Status = ExtractDataSlot(typeMkql);
        return Status;
    }

    void SetParsedRows(std::span<size_t> parsedRows) {
        ParsedRows = parsedRows;
    }

    bool GetIsOptional() {
        return IsOptional;
    }

    size_t GetParsedRowsCount() const {
        return ParsedRowsCount;
    }

    const std::span<size_t>& GetParsedRows() const {
        return ParsedRows;
    }

    TStatus GetStatus() const {
        return Status;
    }

    bool ParseNestedValue(simdjson::builtin::ondemand::value jsonValue, NYql::NUdf::TUnboxedValue& resultValue, TStatus& status,
        const NKikimr::NMiniKQL::TType* type, bool isOptional, std::string_view* rawJson = nullptr) const {
        if (rawJson) {
            *rawJson = jsonValue.raw_json_token();
        }
        Y_ENSURE(HolderFactory);   // should be already verified by ParseNestedType
        simdjson::builtin::ondemand::json_type cellType;
        CHECK_JSON_ERROR(jsonValue.type().get(cellType)) {
            SetParsingError(error, jsonValue, "determine json value type", status);
            return false;
        }

        if (cellType == simdjson::builtin::ondemand::json_type::null) {
            if (isOptional || type->GetKind() == NKikimr::NMiniKQL::TTypeBase::EKind::Optional) {
                resultValue = NYql::NUdf::TUnboxedValuePod();
                return true;
            }
            status = TStatus::Fail(EStatusId::PRECONDITION_FAILED,
                TStringBuilder() << "Found unexpected null value, expected non optional type " << GetTypeName(type));
            return false;
        }

        switch (type->GetKind()) {
            case NKikimr::NMiniKQL::TTypeBase::EKind::Data: {
                auto maybeDataSlot = AS_TYPE(NKikimr::NMiniKQL::TDataType, type)->GetDataSlot();
                Y_ENSURE(maybeDataSlot);
                auto dataSlot = *maybeDataSlot;
                if (dataSlot != NYql::NUdf::EDataSlot::Json) {
                    return ParseDataType(
                        std::move(jsonValue), resultValue, status, dataSlot, isOptional, NYql::NUdf::GetDataTypeInfo(dataSlot).Name);
                } else {
                    return ParseJsonType(std::move(jsonValue), resultValue, status);
                }
            }

            case NKikimr::NMiniKQL::TTypeBase::EKind::Optional: {
                Y_ENSURE(!isOptional);
                return ParseNestedValue(
                    std::move(jsonValue), resultValue, status, AS_TYPE(NKikimr::NMiniKQL::TOptionalType, type)->GetItemType(), true, rawJson);
            }

            case NKikimr::NMiniKQL::TTypeBase::EKind::List: {
                if (cellType != simdjson::builtin::ondemand::json_type::array) {
                    status = TStatus::Fail(EStatusId::PRECONDITION_FAILED,
                        TStringBuilder() << "Failed to parse nested json value (List), expected array, but got " << JsonTypeToString(cellType));
                    return false;
                }
                auto listType = AS_TYPE(NKikimr::NMiniKQL::TListType, type);
                auto itemType = listType->GetItemType();
                auto listBuilder = HolderFactory->NewList();
                auto jsonArray = jsonValue.get_array();
                for (auto elt : jsonArray) {
                    simdjson::builtin::ondemand::value eltValue;
                    CHECK_JSON_ERROR(elt.get(eltValue)) {
                        SetParsingError(error, jsonValue, "parse as array", status);
                        return false;
                    }
                    NYql::NUdf::TUnboxedValue value;
                    if (!ParseNestedValue(std::move(eltValue), value, status, itemType, false)) {
                        return false;
                    }
                    listBuilder->Add(std::move(value));
                }
                if (rawJson) {
                    CHECK_JSON_ERROR(jsonArray.raw_json().get(*rawJson)) {
                        SetParsingError(error, jsonValue, "capture array", status);
                        return false;
                    }
                }
                resultValue = listBuilder->Build();
                break;
            }

            case NKikimr::NMiniKQL::TTypeBase::EKind::Tuple: {
                if (cellType != simdjson::builtin::ondemand::json_type::array) {
                    status = TStatus::Fail(EStatusId::PRECONDITION_FAILED,
                        TStringBuilder() << "Failed to parse nested json value (Tuple), expected array, but got " << JsonTypeToString(cellType));
                    return false;
                }
                auto tupleType = AS_TYPE(NKikimr::NMiniKQL::TTupleType, type);
                auto elementsCount = tupleType->GetElementsCount();
                NYql::NUdf::TUnboxedValue* resultValues;
                resultValue = HolderFactory->CreateDirectArrayHolder(elementsCount, resultValues);
                size_t idx = 0;
                auto jsonArray = jsonValue.get_array();
                for (auto elt : jsonArray) {
                    if (idx == elementsCount) {
                        break;
                    }
                    simdjson::builtin::ondemand::value eltValue;
                    CHECK_JSON_ERROR(elt.get(eltValue)) {
                        SetParsingError(error, jsonValue, "parse as array (tuple)", status);
                        return false;
                    }
                    if (!ParseNestedValue(std::move(eltValue), resultValues[idx], status, tupleType->GetElementType(idx), false)) {
                        return false;
                    }
                    ++idx;
                }
                if (rawJson) {
                    CHECK_JSON_ERROR(jsonArray.raw_json().get(*rawJson)) {
                        SetParsingError(error, jsonValue, "capture tuple", status);
                        return false;
                    }
                }
                for (; idx != elementsCount; ++idx) {
                    // tail must be optional
                    if (tupleType->GetElementType(idx)->GetKind() != NKikimr::NMiniKQL::TTypeBase::EKind::Optional) {
                        status = TStatus::Fail(EStatusId::PRECONDITION_FAILED,
                            TStringBuilder() << "Failed to parse nested json value (Tuple), short json array at index " << idx
                                             << ", expected non optional type " << GetTypeName(tupleType->GetElementType(idx)));
                        return false;
                    }
                }
                break;
            }

            case NKikimr::NMiniKQL::TTypeBase::EKind::Struct: {
                if (cellType != simdjson::builtin::ondemand::json_type::object) {
                    status = TStatus::Fail(EStatusId::PRECONDITION_FAILED,
                        TStringBuilder() << "Failed to parse nested json value (Struct), expected object, but got "
                                         << JsonTypeToString(cellType));
                    return false;
                }
                auto structType = AS_TYPE(NKikimr::NMiniKQL::TStructType, type);
                auto membersCount = structType->GetMembersCount();

                auto it = StructMembers.find(structType);
                Y_ENSURE(it != StructMembers.end());
                const auto& memberNames = it->second;
                Y_ENSURE(memberNames.size() == membersCount);

                NYql::NUdf::TUnboxedValue* resultValues;
                resultValue = HolderFactory->CreateDirectArrayHolder(membersCount, resultValues);
                auto jsonObject = jsonValue.get_object();
                for (auto elt : jsonObject) {
                    std::string_view name;   // fragile; don't use after any other simdjson call
                    {
                        CHECK_JSON_ERROR(ExtractJsonKey(elt, name)) {
                            SetParsingError(error, jsonValue, "parse as object", status);
                            return false;
                        }
                    }
                    auto itName = memberNames.find(name);
                    if (itName == memberNames.end()) {
                        continue;
                    }
                    auto idx = itName->second;

                    simdjson::builtin::ondemand::value eltValue;
                    CHECK_JSON_ERROR(elt.value().get(eltValue)) {
                        SetParsingError(error, jsonValue, "parse as object", status);
                        return false;
                    }

                    if (!ParseNestedValue(std::move(eltValue), resultValues[idx], status, structType->GetMemberType(idx), false)) {
                        return false;
                    }
                }

                if (rawJson) {
                    CHECK_JSON_ERROR(jsonObject.raw_json().get(*rawJson)) {
                        SetParsingError(error, jsonValue, "capture object", status);
                        return false;
                    }
                }
                for (ui32 idx = 0; idx != membersCount; ++idx) {
                    if (!resultValues[idx] && structType->GetMemberType(idx)->GetKind() != NKikimr::NMiniKQL::TTypeBase::EKind::Optional) {
                        status = TStatus::Fail(EStatusId::PRECONDITION_FAILED,
                            TStringBuilder() << "Failed to parse nested json value (Struct), expected non-optional field "
                                             << structType->GetMemberName(idx));
                        return false;
                    }
                }
                break;
            }

            case NKikimr::NMiniKQL::TTypeBase::EKind::Dict: {
                if (cellType != simdjson::builtin::ondemand::json_type::object) {
                    status = TStatus::Fail(EStatusId::PRECONDITION_FAILED,
                        TStringBuilder() << "Failed to parse nested json value (Dict), expected object, but got " << JsonTypeToString(cellType));
                    return false;
                }
                auto jsonObject = jsonValue.get_object();
                {
                    bool isEmpty;
                    CHECK_JSON_ERROR(jsonObject.is_empty().get(isEmpty)) {
                        SetParsingError(error, jsonValue, "parse as object", status);
                        return false;
                    }
                    if (isEmpty) {
                        if (rawJson) {
                            CHECK_JSON_ERROR(jsonObject.raw_json().get(*rawJson)) {
                                SetParsingError(error, jsonValue, "capture dictionary", status);
                                return false;
                            }
                        }
                        resultValue = HolderFactory->GetEmptyContainerLazy();
                        return true;
                    }
                }
                auto dictType = AS_TYPE(NKikimr::NMiniKQL::TDictType, type);
                auto keyType = dictType->GetKeyType();
                Y_ENSURE(keyType->GetKind() == NKikimr::NMiniKQL::TTypeBase::EKind::Data);   // should be already verified, not user-data-error
                auto keyDataSlot = AS_TYPE(NKikimr::NMiniKQL::TDataType, keyType)->GetDataSlot();
                Y_ENSURE(keyDataSlot);   // should be already verified, not user-data-error
                auto payloadType = dictType->GetPayloadType();
                NKikimr::NMiniKQL::TKeyTypes keyTypes;
                bool isTuple;
                bool encoded;
                bool useIHash;
                GetDictionaryKeyTypes(keyType, keyTypes, isTuple, encoded, useIHash);
                Y_ENSURE(!(isTuple || encoded || useIHash));
                status = TStatus::Success();
                resultValue = HolderFactory->CreateDirectHashedDictHolder([&, this](auto& map) {
                    for (auto elt : jsonObject) {
                        std::string_view name;   // fragile; don't use after any other simdjson call
                        {
                            CHECK_JSON_ERROR(ExtractJsonKey(elt, name)) {
                                SetParsingError(error, jsonValue, "parse as object", status);
                                return;
                            }
                        }
                        NYql::NUdf::TUnboxedValue key = NKikimr::NMiniKQL::ValueFromString(*keyDataSlot, name);   // returns non-owning TUVPod
                        simdjson::builtin::ondemand::value eltValue;
                        CHECK_JSON_ERROR(elt.value().get(eltValue)) {
                            SetParsingError(error, jsonValue, "parse as object", status);
                            return;
                        }
                        NYql::NUdf::TUnboxedValue payload;
                        if (!ParseNestedValue(std::move(eltValue), payload, status, payloadType, false)) {
                            return;
                        }
                        map.emplace(std::move(key), std::move(payload));
                    }
                }, keyTypes, false, true, nullptr, nullptr, nullptr);
                if (status.IsSuccess() && rawJson) {
                    CHECK_JSON_ERROR(jsonObject.raw_json().get(*rawJson)) {
                        SetParsingError(error, jsonValue, "capture dictionary", status);
                        return false;
                    }
                }
                return status.IsSuccess();
            }

            default:
                // should've been handled in ParseNestedType
                status = TStatus::Fail(EStatusId::UNSUPPORTED, TStringBuilder() << "Unsupported type kind: " << type->GetKindAsStr());
                return false;
        }
        return true;
    }

    void CommitProjection(size_t rowId, NYql::NUdf::TUnboxedValue value, NYql::NUdf::TUnboxedValue& result) {
        ParsedRows[ParsedRowsCount++] = rowId;
        Y_DEBUG_ABORT_UNLESS(ValidateObjectRefs(value));
        result = LockObject(std::move(value));
    }

    bool HasParsedRow(size_t rowId) const {
        return ParsedRowsCount > 0 && ParsedRows[ParsedRowsCount - 1] == rowId;
    }

    bool ParseJsonValue(ui64 offset, size_t rowId, simdjson::builtin::ondemand::value jsonValue, NYql::NUdf::TUnboxedValue& resultValue,
        bool collectErrors = false) {
        if (Y_UNLIKELY(!collectErrors && !SkipErrors && Status.IsFail())) {
            return false;
        }
        if (HasParsedRow(rowId)) {
            // duplicated key, ignore
            return true;
        }
        ParsedRows[ParsedRowsCount++] = rowId;
        if (SkipErrors || collectErrors) {
            // Legacy strict mode retains a failed status across subsequent rows.
            Status = TStatus::Success();
        }
        bool success = false;
        if (TypeMkql) {
            success = ParseNestedValue(std::move(jsonValue), resultValue, Status, TypeMkql, IsOptional);
        } else if (DataSlot != NYql::NUdf::EDataSlot::Json) {
            success = ParseDataType(std::move(jsonValue), resultValue, Status);
        } else {
            success = ParseJsonType(std::move(jsonValue), resultValue, Status);
        }
        Y_DEBUG_ABORT_UNLESS(ValidateObjectRefs(resultValue));
        resultValue = LockObject(std::move(resultValue));

        if (Y_UNLIKELY(Status.IsFail())) {
            if (SkipErrors) {
                return false;
            }
            Status.AddParentIssue(TStringBuilder() << "Failed to parse json string at offset " << offset << ", got parsing error for column '"
                                                   << TStringBuf(Name) << "' with type " << TStringBuf(TypeYson));
            return false;
        }
        return success;
    }

    void ValidateNumberValues(size_t expectedNumberValues, std::span<const ui64> offsets) {
        if (Status.IsFail()) {
            return;
        }
        if (Y_UNLIKELY(!IsOptional && ParsedRowsCount < expectedNumberValues)) {
            Status = TStatus::Fail(EStatusId::PRECONDITION_FAILED,
                TStringBuilder() << "Failed to parse json messages, found " << expectedNumberValues - ParsedRowsCount
                                 << " missing values in non optional column '" << TStringBuf(Name) << "' with type " << TStringBuf(TypeYson)
                                 << ", buffered offsets: " << JoinSeq(' ', offsets));
        }
    }

    void ClearParsedRows() {
        ParsedRowsCount = 0;
        Status = TStatus::Success();
    }

    bool ClearParsedRow(size_t rowId) {
        if (HasParsedRow(rowId)) {
            --ParsedRowsCount;
            return true;
        }
        return false;
    }

    bool ValidateObjectRefs(const NYql::NUdf::TUnboxedValue& value) {
        return TypeMkql ? ValidateObjectRefs(TypeMkql, value) : true;
    }

private:
    bool ValidateObjectRefs(const NKikimr::NMiniKQL::TType* type, const NYql::NUdf::TUnboxedValue& value, i32 expectedRefs = 1) {
        if (value.RefCount() == -1) {   // NULL/POD/Embedded String
            return true;
        }
        if (type->IsOptional()) {
            type = AS_TYPE(NKikimr::NMiniKQL::TOptionalType, type)->GetItemType();
        }
        switch (type->GetKind()) {
            case NKikimr::NMiniKQL::TTypeBase::EKind::Data:
                if (value.RefCount() != expectedRefs) {
                    Y_DEBUG_ABORT("%s", (TStringBuilder() << value.RefCount() << "!=" << expectedRefs).c_str());
                    return false;
                }
                return true;

            case NKikimr::NMiniKQL::TTypeBase::EKind::Struct: {
                if (!value.IsBoxed()) {
                    Y_DEBUG_ABORT();
                    return false;
                }

                auto structType = AS_TYPE(NKikimr::NMiniKQL::TStructType, type);
                auto membersCount = structType->GetMembersCount();
                if (value.RefCount() != expectedRefs) {
                    if (membersCount == 0) {
                        return true;
                    }
                    Y_DEBUG_ABORT("%s", (TStringBuilder() << value.RefCount() << "!=" << expectedRefs).c_str());
                    return false;
                }
                auto elements = value.GetElements();
                for (ui32 i = 0; i < membersCount; ++i) {
                    if (!ValidateObjectRefs(structType->GetMemberType(i), elements[i])) {
                        Y_DEBUG_ABORT();
                        return false;
                    }
                }
                break;
            }
            case NKikimr::NMiniKQL::TTypeBase::EKind::Tuple: {
                if (!value.IsBoxed()) {
                    Y_DEBUG_ABORT();
                    return false;
                }
                auto tupleType = AS_TYPE(NKikimr::NMiniKQL::TTupleType, type);
                auto elementsCount = tupleType->GetElementsCount();
                if (value.RefCount() != expectedRefs) {
                    if (elementsCount == 0) {   // special case: shared empty list
                        return true;
                    }
                    Y_DEBUG_ABORT("%s", (TStringBuilder() << value.RefCount() << "!=" << expectedRefs).c_str());
                    return false;
                }
                auto elements = value.GetElements();
                for (ui32 i = 0; i < elementsCount; ++i) {
                    if (!ValidateObjectRefs(tupleType->GetElementType(i), elements[i])) {
                        Y_DEBUG_ABORT("%d", i);
                        return false;
                    }
                }
                break;
            }
            case NKikimr::NMiniKQL::TTypeBase::EKind::List: {
                if (!value.IsBoxed()) {
                    Y_DEBUG_ABORT();
                    return false;
                }
                if (value.RefCount() != expectedRefs) {
                    if (value.GetListLength() == 0) {   // special case: shared empty list
                        return true;
                    }
                    Y_DEBUG_ABORT("%s", (TStringBuilder() << value.RefCount() << "!=" << expectedRefs).c_str());
                    return false;
                }
                auto listType = AS_TYPE(NKikimr::NMiniKQL::TListType, type);
                auto itemType = listType->GetItemType();
                auto listIterator = value.GetListIterator();

                for (NYql::NUdf::TUnboxedValue itemValue; listIterator.Next(itemValue);) {
                    if (!ValidateObjectRefs(itemType, itemValue, 2)) {   // two refs expected: one from object, one from itemValue
                        Y_DEBUG_ABORT();
                        return false;
                    }
                }
                break;
            }

            case NKikimr::NMiniKQL::TTypeBase::EKind::Dict: {
                if (!value.IsBoxed()) {
                    Y_DEBUG_ABORT();
                    return false;
                }
                if (value.RefCount() != expectedRefs) {
                    if (value.GetDictLength() == 0) {   // special case: shared empty dict
                        return true;
                    }
                    Y_DEBUG_ABORT("%s", (TStringBuilder() << value.RefCount() << "!=" << expectedRefs).c_str());
                    return false;
                }
                auto dictType = AS_TYPE(NKikimr::NMiniKQL::TDictType, type);
                auto keyType = dictType->GetKeyType();
                auto valueType = dictType->GetPayloadType();
                auto dictIterator = value.GetDictIterator();

                for (NYql::NUdf::TUnboxedValue keyValue, payload; dictIterator.NextPair(keyValue, payload);) {
                    if (!ValidateObjectRefs(keyType, keyValue, 2)) {   // two refs expected: one from object, one from keyValue
                        Y_DEBUG_ABORT();
                        return false;
                    }
                    if (!ValidateObjectRefs(valueType, payload, 2)) {   // two refs expected: one from object, one from payload
                        Y_DEBUG_ABORT();
                        return false;
                    }
                }
                break;
            }
            default:
                Y_ABORT();
        }
        return true;
    }

    TStatus ParseNestedType(const NKikimr::NMiniKQL::TType* type, bool isOptional = false) {
        if (!HolderFactory) {
            return TStatus::Fail(
                EStatusId::UNSUPPORTED, "Structured Json Parsing is disabled. Please contact your system administrator to enable it");
        }
        switch (type->GetKind()) {
            case NKikimr::NMiniKQL::TTypeBase::EKind::Data: {
                auto dataSlot = AS_TYPE(NKikimr::NMiniKQL::TDataType, type)->GetDataSlot();
                if (!dataSlot) {
                    return TStatus::Fail(EStatusId::UNSUPPORTED, TStringBuilder() << "DataType has no DataSlot");
                }
                return TStatus::Success();
            }

            case NKikimr::NMiniKQL::TTypeBase::EKind::Optional: {
                if (isOptional) {
                    return TStatus::Fail(EStatusId::UNSUPPORTED, TStringBuilder() << "Nested optionals is not supported as input type");
                }
                return ParseNestedType(AS_TYPE(NKikimr::NMiniKQL::TOptionalType, type)->GetItemType(), true);
            }

            case NKikimr::NMiniKQL::TTypeBase::EKind::Struct: {
                auto structType = AS_TYPE(NKikimr::NMiniKQL::TStructType, type);
                auto membersCount = structType->GetMembersCount();

                auto [it, inserted] = StructMembers.try_emplace(structType);
                auto& memberNames = it->second;
                if (!inserted) {
                    Y_ENSURE(membersCount == memberNames.size());
                    break;
                }

                for (ui32 idx = 0; idx != membersCount; ++idx) {
                    auto success = ParseNestedType(structType->GetMemberType(idx));
                    if (!success) {
                        return success;
                    }

                    auto [_, nameInserted] = memberNames.emplace(structType->GetMemberName(idx), idx);
                    Y_ENSURE(nameInserted);
                }
                break;
            }

            case NKikimr::NMiniKQL::TTypeBase::EKind::Dict: {
                auto dictType = AS_TYPE(NKikimr::NMiniKQL::TDictType, type);
                auto keyType = dictType->GetKeyType();
                if (keyType->GetKind() != NKikimr::NMiniKQL::TTypeBase::EKind::Data) {
                    return TStatus::Fail(EStatusId::UNSUPPORTED,
                        TStringBuilder() << "Dict key type: expected either String, or Utf8, but got " << keyType->GetKindAsStr());
                }
                auto keyTypeSlot = AS_TYPE(NKikimr::NMiniKQL::TDataType, keyType)->GetDataSlot();
                if (!IsIn({ NYql::NUdf::EDataSlot::String, NYql::NUdf::EDataSlot::Utf8 }, keyTypeSlot)) {
                    return TStatus::Fail(
                        EStatusId::UNSUPPORTED, TStringBuilder() << "Dict key type: expected either String, or Utf8, but got "
                                                                 << (keyTypeSlot ? NYql::NUdf::GetDataTypeInfo(*keyTypeSlot).Name : "<empty>"));
                }
                return ParseNestedType(dictType->GetPayloadType());
            }

            case NKikimr::NMiniKQL::TTypeBase::EKind::List: {
                auto listType = AS_TYPE(NKikimr::NMiniKQL::TListType, type);
                return ParseNestedType(listType->GetItemType());
            }

            case NKikimr::NMiniKQL::TTypeBase::EKind::Tuple: {
                auto tupleType = AS_TYPE(NKikimr::NMiniKQL::TTupleType, type);
                auto elementsCount = tupleType->GetElementsCount();

                for (ui32 idx = 0; idx != elementsCount; ++idx) {
                    auto success = ParseNestedType(tupleType->GetElementType(idx));
                    if (!success) {
                        return success;
                    }
                }
                break;
            }

            default: {
                return TStatus::Fail(EStatusId::UNSUPPORTED, TStringBuilder() << "Unsupported type kind: " << type->GetKindAsStr());
            }
        }
        return TStatus::Success();
    }

    TStatus ExtractDataSlot(const NKikimr::NMiniKQL::TType* type) {
        switch (type->GetKind()) {
            case NKikimr::NMiniKQL::TTypeBase::EKind::Data: {
                auto slotStatus = GetDataSlot(type);
                if (slotStatus.IsFail()) {
                    return slotStatus;
                }
                DataSlot = slotStatus.DetachResult();
                DataTypeName = NYql::NUdf::GetDataTypeInfo(DataSlot).Name;
                return TStatus::Success();
            }

            case NKikimr::NMiniKQL::TTypeBase::EKind::Optional: {
                if (IsOptional) {
                    return TStatus::Fail(EStatusId::UNSUPPORTED, TStringBuilder() << "Nested optionals is not supported as input type");
                }
                IsOptional = true;
                return ExtractDataSlot(AS_TYPE(NKikimr::NMiniKQL::TOptionalType, type)->GetItemType());
            }
            case NKikimr::NMiniKQL::TTypeBase::EKind::Dict:
            case NKikimr::NMiniKQL::TTypeBase::EKind::Tuple:
            case NKikimr::NMiniKQL::TTypeBase::EKind::Struct:
            case NKikimr::NMiniKQL::TTypeBase::EKind::List: {
                TypeMkql = type;
                return ParseNestedType(type);
            }

            default: {
                return TStatus::Fail(EStatusId::UNSUPPORTED, TStringBuilder() << "Unsupported type kind: " << type->GetKindAsStr());
            }
        }
    }

    Y_FORCE_INLINE bool ParseDataType(
        simdjson::builtin::ondemand::value jsonValue, NYql::NUdf::TUnboxedValue& resultValue, TStatus& status) const {
        return ParseDataType(jsonValue, resultValue, status, DataSlot, IsOptional, DataTypeName);
    }

    Y_FORCE_INLINE bool ParseDataType(simdjson::builtin::ondemand::value jsonValue, NYql::NUdf::TUnboxedValue& resultValue, TStatus& status,
        NYql::NUdf::EDataSlot dataSlot, bool isOptional, const TStringBuf dataTypeName) const {
        simdjson::builtin::ondemand::json_type cellType;
        CHECK_JSON_ERROR(jsonValue.type().get(cellType)) {
            SetParsingError(error, jsonValue, "determine json value type", status);
            return false;
        }

        switch (cellType) {
            case simdjson::builtin::ondemand::json_type::number: {
                switch (dataSlot) {
                    case NYql::NUdf::EDataSlot::Int8:
                        ParseJsonNumber<i8>(jsonValue.get_int64(), resultValue, status);
                        break;
                    case NYql::NUdf::EDataSlot::Int16:
                        ParseJsonNumber<i16>(jsonValue.get_int64(), resultValue, status);
                        break;
                    case NYql::NUdf::EDataSlot::Int32:
                        ParseJsonNumber<i32>(jsonValue.get_int64(), resultValue, status);
                        break;
                    case NYql::NUdf::EDataSlot::Int64:
                        ParseJsonNumber<i64>(jsonValue.get_int64(), resultValue, status);
                        break;

                    case NYql::NUdf::EDataSlot::Uint8:
                        ParseJsonNumber<ui8>(jsonValue.get_uint64(), resultValue, status);
                        break;
                    case NYql::NUdf::EDataSlot::Uint16:
                        ParseJsonNumber<ui16>(jsonValue.get_uint64(), resultValue, status);
                        break;
                    case NYql::NUdf::EDataSlot::Uint32:
                        ParseJsonNumber<ui32>(jsonValue.get_uint64(), resultValue, status);
                        break;
                    case NYql::NUdf::EDataSlot::Uint64:
                        ParseJsonNumber<ui64>(jsonValue.get_uint64(), resultValue, status);
                        break;

                    case NYql::NUdf::EDataSlot::Double:
                        ParseJsonDouble<double>(jsonValue.get_double(), resultValue, status);
                        break;
                    case NYql::NUdf::EDataSlot::Float:
                        ParseJsonDouble<float>(jsonValue.get_double(), resultValue, status);
                        break;

                    default:
                        status = TStatus::Fail(
                            EStatusId::PRECONDITION_FAILED, TStringBuilder() << "Number value is not expected for data type " << dataTypeName);
                        break;
                }
                if (Y_UNLIKELY(status.IsFail())) {
                    status.AddParentIssue(TStringBuilder() << "Failed to parse data type " << dataTypeName << " from json number (raw: '"
                                                           << TruncateString(jsonValue.raw_json_token()) << "')");
                }
                // A failed conversion may leave a previous value in this slot
                // (for example, after a duplicate nested member).
                return status.IsSuccess() && resultValue.HasValue();
            }

            case simdjson::builtin::ondemand::json_type::string: {
                std::string_view rawString;
                CHECK_JSON_ERROR(jsonValue.get_string(rawString)) {
                    SetParsingError(error, jsonValue, "extract json string", status);
                    return false;
                }

                resultValue = NKikimr::NMiniKQL::ValueFromString(dataSlot, rawString);
                if (Y_UNLIKELY(!resultValue)) {
                    status =
                        TStatus::Fail(EStatusId::BAD_REQUEST, TStringBuilder() << "Failed to parse data type " << dataTypeName
                                                                               << " from json string: '" << TruncateString(rawString) << "'");
                }
                return resultValue.HasValue();
            }

            case simdjson::builtin::ondemand::json_type::array:
            case simdjson::builtin::ondemand::json_type::object: {
                std::string_view rawJson;
                CHECK_JSON_ERROR(jsonValue.raw_json().get(rawJson)) {
                    SetParsingError(error, jsonValue, "extract json value", status);
                    return false;
                }
                status = TStatus::Fail(EStatusId::PRECONDITION_FAILED,
                    TStringBuilder() << "Found unexpected nested value (raw: '" << TruncateString(rawJson) << "'), expected data type "
                                     << dataTypeName << ", please use Json type for nested values");
                return false;
            }

            case simdjson::builtin::ondemand::json_type::boolean: {
                if (Y_UNLIKELY(dataSlot != NYql::NUdf::EDataSlot::Bool)) {
                    status = TStatus::Fail(
                        EStatusId::PRECONDITION_FAILED, TStringBuilder() << "Found unexpected bool value, expected data type " << dataTypeName);
                    return false;
                }

                bool boolValue;
                CHECK_JSON_ERROR(jsonValue.get_bool().get(boolValue)) {
                    SetParsingError(error, jsonValue, "extract json bool", status);
                    return false;
                }

                resultValue = NYql::NUdf::TUnboxedValuePod(boolValue);
                return true;
            }

            case simdjson::builtin::ondemand::json_type::null: {
                if (Y_UNLIKELY(!isOptional)) {
                    status = TStatus::Fail(EStatusId::PRECONDITION_FAILED,
                        TStringBuilder() << "Found unexpected null value, expected non optional data type " << dataTypeName);
                    return false;
                }

                resultValue = NYql::NUdf::TUnboxedValuePod();
                return true;
            }
            case simdjson::builtin::ondemand::json_type::unknown: {
                std::string_view rawString;
                CHECK_JSON_ERROR(jsonValue.get_string(rawString)) {
                    SetParsingError(error, jsonValue, "extract json string", status);
                    return false;
                }
                status = TStatus::Fail(EStatusId::BAD_REQUEST, TStringBuilder() << "Failed to parse data type " << dataTypeName
                                                                                << " from json string: '" << TruncateString(rawString) << "'");
                return false;
            }
        }
    }

    Y_FORCE_INLINE bool ParseJsonType(
        simdjson::builtin::ondemand::value jsonValue, NYql::NUdf::TUnboxedValue& resultValue, TStatus& status) const {
        std::string_view rawJson;
        CHECK_JSON_ERROR(jsonValue.raw_json().get(rawJson)) {
            SetParsingError(error, jsonValue, "extract json value", status);
            return false;
        }

        if (Y_UNLIKELY(!NYql::NDom::IsValidJson(rawJson))) {
            status = TStatus::Fail(EStatusId::BAD_REQUEST, TStringBuilder() << "Found bad json value: '" << TruncateString(rawJson) << "'");
            return false;
        }

        resultValue = NKikimr::NMiniKQL::MakeString(rawJson);
        return true;
    }

    template <typename TResult, typename TJsonNumber>
    Y_FORCE_INLINE static void ParseJsonNumber(
        simdjson::simdjson_result<TJsonNumber> jsonNumber, NYql::NUdf::TUnboxedValue& resultValue, TStatus& status) {
        CHECK_JSON_ERROR(jsonNumber.error()) {
            status = TStatus::Fail(
                EStatusId::BAD_REQUEST, TStringBuilder() << "Failed to extract json integer number, error: " << simdjson::error_message(error));
            return;
        }

        TJsonNumber number = jsonNumber.value();
        if (Y_UNLIKELY(number < std::numeric_limits<TResult>::min() || std::numeric_limits<TResult>::max() < number)) {
            status = TStatus::Fail(EStatusId::BAD_REQUEST, TStringBuilder()
                                                               << "Number is out of range [" << ToString(std::numeric_limits<TResult>::min())
                                                               << ", " << ToString(std::numeric_limits<TResult>::max()) << "]");
            return;
        }

        resultValue = NYql::NUdf::TUnboxedValuePod(static_cast<TResult>(number));
    }

    template <typename TResult>
    Y_FORCE_INLINE static void ParseJsonDouble(
        simdjson::simdjson_result<double> jsonNumber, NYql::NUdf::TUnboxedValue& resultValue, TStatus& status) {
        CHECK_JSON_ERROR(jsonNumber.error()) {
            status = TStatus::Fail(
                EStatusId::BAD_REQUEST, TStringBuilder() << "Failed to extract json float number, error: " << simdjson::error_message(error));
            return;
        }

        const double number = jsonNumber.value();
        if (Y_UNLIKELY(number < std::numeric_limits<TResult>::lowest() || number > std::numeric_limits<TResult>::max())) {
            status = TStatus::Fail(EStatusId::BAD_REQUEST, "Floating point number is out of range");
            return;
        }

        resultValue = NYql::NUdf::TUnboxedValuePod(static_cast<TResult>(number));
    }

    static void SetParsingError(
        simdjson::error_code error, simdjson::builtin::ondemand::value jsonValue, const TString& description, TStatus& status) {
        status = TStatus::Fail(EStatusId::BAD_REQUEST, TStringBuilder() << "Failed to " << description << ", current token: '"
                                                                        << TruncateString(jsonValue.raw_json_token())
                                                                        << "', error: " << simdjson::error_message(error));
    }

private:
    NKikimr::NMiniKQL::THolderFactory* HolderFactory;
    TStructMembers StructMembers;
    const NKikimr::NMiniKQL::TType* ProjectionType = nullptr;
    const NKikimr::NMiniKQL::TType* TypeMkql = nullptr;   // for complex types
    NYql::NUdf::EDataSlot DataSlot;
    TStringBuf DataTypeName;
    bool IsOptional = false;
    bool SkipErrors = false;

    size_t ParsedRowsCount = 0;
    std::span<size_t> ParsedRows;
    TStatus Status = TStatus::Success();
};

// Conservative estimate for non-threaded simdjson: structural indexes use
// ~4 bytes per input byte, unescaped strings ~5/3. Double their sum for growth
// (old and new buffers coexist), rounded up to 12. The 64 KiB covers depth stacks,
// padding and fixed state; our input copy is charged separately by the allocator.
// Streaming also allocates at least MINIMAL_BATCH_SIZE.
size_t EstimateSimdJsonMemory(size_t size) {
    return 12 * std::max(size, simdjson::ondemand::MINIMAL_BATCH_SIZE) + 64_KB;
}

// All leaf and legacy replays run sequentially. Keep one parser and reservation
// per topic parser rather than retaining a quota-rounded allocation per field.
struct TJsonReplayState {
    TJsonReplayState(const NYql::NDq::IMemoryQuotaManager::TPtr& manager, const NMonitoring::TDynamicCounterPtr& counters)
        : Memory(manager, "JsonReplayParserMemory", counters)
    {
        Parser.threaded = false;
    }

    // Destroy the buffer and parser before returning their quota.
    TMemoryQuota Memory;
    simdjson::ondemand::parser Parser;
    TParserString Buffer;
};

// A compiled union of projections. Scratch values never share owned storage:
// decoding is shared, while every output retains the parser's unique ownership.
class TSharedJsonProjection {
    using TType = NKikimr::NMiniKQL::TType;
    using TKind = NKikimr::NMiniKQL::TTypeBase::EKind;
    using TValue = NYql::NUdf::TUnboxedValue;
    using TSlot = NYql::NUdf::EDataSlot;

    struct TTarget {
        TColumnParser* Column;
        const TType* Type;
        bool Optional = false;
        bool TopLevel = false;

        TTarget(TColumnParser* column, const TType* type, bool topLevel = false)
            : Column(column)
            , Type(type)
            , TopLevel(topLevel)
        {
            if (Type->IsOptional()) {
                Optional = true;
                Type = AS_TYPE(NKikimr::NMiniKQL::TOptionalType, Type)->GetItemType();
            }
        }

        bool IsJson() const {
            return Type->IsData() && AS_TYPE(NKikimr::NMiniKQL::TDataType, Type)->GetDataSlot() == TSlot::Json;
        }
    };

    struct TNode;

    struct TBinding {
        size_t Parent;
        size_t Slot;
    };

    struct TEdge {
        TParserVector<TBinding> Bindings;
        std::unique_ptr<TNode> Node;
    };

    struct TNode {
        TParserVector<TTarget> Targets;
        TParserVector<size_t> Typed;
        TParserVector<size_t> Json;
        TKind Kind = TKind::Data;
        bool Direct = false;
        bool SamePrimitive = true;
        bool Mixed = false;
        absl::flat_hash_map<std::string_view, TEdge> Members;
        TParserVector<TEdge> Elements;
        TEdge Wildcard;
        TParserVector<TValue> Values;
        TParserVector<NYql::NUdf::IListValueBuilder::TPtr> Lists;
        using TEntry = std::pair<TValue, TValue>;
        TParserVector<TParserVector<TEntry>> Dictionaries;
    };

public:
    TSharedJsonProjection(TParserVector<TColumnParser>& columns, const TParserVector<size_t>& ids, TJsonReplayState& replay, bool allowMixed,
        const NMonitoring::TDynamicCounterPtr& counters)
        : AllowMixed(allowMixed)
        , Replay(replay)
    {
        TParserVector<TTarget> targets;
        for (auto id : ids) {
            targets.emplace_back(&columns[id], columns[id].ProjectionType, true);
        }
        Root = Compile(targets);
        if (!Root) {
            // Mixed wildcard/indexed schemas can expand exponentially. Discard
            // the bounded speculative plan and replay the original projections.
            counters->GetCounter("JsonProjectionPlanBudgetFallbacks", true)->Inc();
            MetadataSize = 0;
            Root = Compile(std::move(targets), true);
        }
    }

    size_t GetMetadataSize() const {
        return MetadataSize;
    }

    bool Parse(simdjson::ondemand::value value) {
        bool success = false;
        Y_DEFER {
            if (!success) {
                Clear();
            }
        };
        success = Decode(*Root, value);
        return success;
    }

    TValue Take(size_t index) {
        return std::move(Root->Values[index]);
    }

    void Clear() {
        Clear(*Root);
    }

    void ClearPending() {
        if (std::any_of(Root->Values.begin(), Root->Values.end(), [](const auto& value) {
                return bool(value);
            })) {
            Clear();
        }
    }

private:
    static const TType* ChildType(const TTarget& target, size_t slot) {
        switch (target.Type->GetKind()) {
            case TKind::Struct:
                return AS_TYPE(NKikimr::NMiniKQL::TStructType, target.Type)->GetMemberType(slot);
            case TKind::Tuple:
                return AS_TYPE(NKikimr::NMiniKQL::TTupleType, target.Type)->GetElementType(slot);
            case TKind::List:
                return AS_TYPE(NKikimr::NMiniKQL::TListType, target.Type)->GetItemType();
            case TKind::Dict:
                return AS_TYPE(NKikimr::NMiniKQL::TDictType, target.Type)->GetPayloadType();
            default:
                Y_ABORT();
        }
    }

    bool CompileEdge(TEdge& edge, const TParserVector<TTarget>& parents) {
        if (edge.Bindings.empty()) {
            return true;
        }
        TParserVector<TTarget> targets;
        for (auto binding : edge.Bindings) {
            const auto& parent = parents[binding.Parent];
            targets.emplace_back(parent.Column, ChildType(parent, binding.Slot));
        }
        edge.Node = Compile(std::move(targets));
        return bool(edge.Node);
    }

    std::unique_ptr<TNode> Compile(TParserVector<TTarget> targets, bool isolated = false) {
        // Bound both nodes and per-node target storage before allocating. This
        // caps repeated subtree expansion independently of schema nesting depth.
        constexpr size_t maxCompiledNodes = 1024;
        constexpr size_t maxCompiledTargets = 16384;
        if (!isolated && (++CompiledNodes > maxCompiledNodes || (CompiledTargets += targets.size()) > maxCompiledTargets)) {
            return nullptr;
        }
        auto node = std::make_unique<TNode>();
        MetadataSize += sizeof(TNode);
        node->Targets = std::move(targets);
        node->Values.resize(node->Targets.size());
        for (size_t i = 0; i < node->Targets.size(); ++i) {
            (node->Targets[i].IsJson() ? node->Json : node->Typed).push_back(i);
        }
        if (isolated) {
            node->Kind = TKind::Variant;
            return node;
        }
        if (node->Typed.empty()) {
            return node;
        }
        node->Kind = node->Targets[node->Typed.front()].Type->GetKind();
        if (node->Typed.size() == 1) {
            // One typed decoder plus any raw Json sinks: preserve the direct
            // decoder's speed, and capture its container boundaries afterwards.
            node->Direct = true;
            return node;
        }
        for (auto id : node->Typed) {
            auto kind = node->Targets[id].Type->GetKind();
            if (kind != node->Kind) {
                node->Mixed = true;
            }
            if (node->Kind == TKind::Data &&
                (kind != TKind::Data || AS_TYPE(NKikimr::NMiniKQL::TDataType, node->Targets[id].Type)->GetDataSlot() !=
                                            AS_TYPE(NKikimr::NMiniKQL::TDataType, node->Targets[node->Typed.front()].Type)->GetDataSlot())) {
                node->SamePrimitive = false;
            }
        }
        const bool objects = std::all_of(node->Typed.begin(), node->Typed.end(), [&](auto id) {
            auto kind = node->Targets[id].Type->GetKind();
            return kind == TKind::Struct || kind == TKind::Dict;
        });
        const bool arrays = std::all_of(node->Typed.begin(), node->Typed.end(), [&](auto id) {
            auto kind = node->Targets[id].Type->GetKind();
            return kind == TKind::List || kind == TKind::Tuple;
        });
        if (!AllowMixed && std::any_of(node->Typed.begin(), node->Typed.end(), [&](auto id) {
                const auto kind = node->Targets[id].Type->GetKind();
                return kind == TKind::Dict || kind == TKind::Tuple;
            })) {
            node->Kind = TKind::Variant;
            return node;
        }
        // Each distinct member/index needs a child, plus one for the wildcard.
        // Count bindings before growing the tables, including wildcard fan-out.
        size_t childNodes = maxCompiledNodes - CompiledNodes;
        size_t childTargets = maxCompiledTargets - CompiledTargets;
        if (objects || arrays) {
            for (auto id : node->Typed) {
                const auto type = node->Targets[id].Type;
                if (type->GetKind() == TKind::Dict || type->GetKind() == TKind::List) {
                    node->Wildcard.Bindings.push_back({ id, 0 });
                }
            }
            if (!node->Wildcard.Bindings.empty()) {
                if (!childNodes || node->Wildcard.Bindings.size() > childTargets) {
                    return nullptr;
                }
                --childNodes;
                childTargets -= node->Wildcard.Bindings.size();
            }
        }
        const size_t wildcards = node->Wildcard.Bindings.size();
        if (objects) {
            node->Kind = TKind::Struct;
            for (auto id : node->Typed) {
                const auto& target = node->Targets[id];
                if (target.Type->GetKind() == TKind::Dict) {
                    continue;
                }
                auto type = AS_TYPE(NKikimr::NMiniKQL::TStructType, target.Type);
                if (type->GetMembersCount() > childNodes || type->GetMembersCount() > childTargets) {
                    return nullptr;
                }
                childTargets -= type->GetMembersCount();
                for (size_t slot = 0; slot < type->GetMembersCount(); ++slot) {
                    const auto name = type->GetMemberName(slot);
                    const std::string_view key(name.data(), name.size());
                    if (!node->Members.contains(key)) {
                        if (node->Members.size() == childNodes || wildcards > childTargets) {
                            return nullptr;
                        }
                        childTargets -= wildcards;
                    }
                    node->Members[key].Bindings.push_back({ id, slot });
                }
            }
            for (auto& [name, edge] : node->Members) {
                edge.Bindings.insert(edge.Bindings.end(), node->Wildcard.Bindings.begin(), node->Wildcard.Bindings.end());
                if (!CompileEdge(edge, node->Targets)) {
                    return nullptr;
                }
            }
            if (!CompileEdge(node->Wildcard, node->Targets)) {
                return nullptr;
            }
            MetadataSize += node->Members.capacity() * (sizeof(decltype(node->Members)::value_type) + 1);
        } else if (arrays) {
            node->Kind = TKind::List;
            size_t tupleSize = 0;
            for (auto id : node->Typed) {
                const auto& target = node->Targets[id];
                if (target.Type->GetKind() == TKind::Tuple) {
                    const size_t count = AS_TYPE(NKikimr::NMiniKQL::TTupleType, target.Type)->GetElementsCount();
                    if (count > childNodes || count > childTargets) {
                        return nullptr;
                    }
                    childTargets -= count;
                    tupleSize = std::max(tupleSize, count);
                }
            }
            if (tupleSize * wildcards > childTargets) {
                return nullptr;
            }
            node->Elements.resize(tupleSize);
            for (size_t slot = 0; slot < tupleSize; ++slot) {
                auto& edge = node->Elements[slot];
                edge.Bindings = node->Wildcard.Bindings;
                for (auto id : node->Typed) {
                    auto type = node->Targets[id].Type;
                    if (type->GetKind() == TKind::Tuple && slot < AS_TYPE(NKikimr::NMiniKQL::TTupleType, type)->GetElementsCount()) {
                        edge.Bindings.push_back({ id, slot });
                    }
                }
                if (!CompileEdge(edge, node->Targets)) {
                    return nullptr;
                }
            }
            if (!CompileEdge(node->Wildcard, node->Targets)) {
                return nullptr;
            }
        } else if (node->Kind != TKind::Data || node->Mixed) {
            // Incompatible container shapes stay on the isolated legacy path.
            node->Kind = TKind::Variant;
        }
        return node;
    }

    static void Clear(TNode& node) {
        for (auto& value : node.Values) {
            value.Clear();
        }
        node.Lists.clear();
        node.Dictionaries.clear();
        for (auto& [name, edge] : node.Members) {
            Clear(*edge.Node);
        }
        for (auto& edge : node.Elements) {
            Clear(*edge.Node);
        }
        if (node.Wildcard.Node) {
            Clear(*node.Wildcard.Node);
        }
    }

    static bool FinishJson(TNode& node, std::string_view raw) {
        if (node.Json.empty()) {
            return true;
        }
        if (!NYql::NDom::IsValidJson(raw)) {
            return false;
        }
        for (auto id : node.Json) {
            node.Values[id] = NKikimr::NMiniKQL::MakeString(raw);
        }
        return true;
    }

    bool ReplayLeaf(TNode& node, simdjson::ondemand::value value) {
        std::string_view raw;
        if (value.raw_json().get(raw)) {
            return false;
        }
        const size_t size = raw.size() + 2;
        Replay.Memory.Reserve(EstimateSimdJsonMemory(size));
        Replay.Buffer.resize(size + simdjson::SIMDJSON_PADDING);
        Replay.Buffer[0] = '[';
        std::copy(raw.begin(), raw.end(), Replay.Buffer.begin() + 1);
        Replay.Buffer[size - 1] = ']';
        simdjson::ondemand::document document;
        if (Replay.Parser.iterate(Replay.Buffer.data(), size, Replay.Buffer.size()).get(document)) {
            return false;
        }
        for (auto id : node.Typed) {
            document.rewind();
            simdjson::ondemand::array array;
            if (document.get_array().get(array)) {
                return false;
            }
            auto element = *array.begin();
            if (element.error()) {
                return false;
            }
            const auto& target = node.Targets[id];
            TStatus status = TStatus::Success();
            if (target.Type->IsData()) {
                const auto slot = *AS_TYPE(NKikimr::NMiniKQL::TDataType, target.Type)->GetDataSlot();
                if (!target.Column->ParseDataType(
                        element.value_unsafe(), node.Values[id], status, slot, target.Optional, NYql::NUdf::GetDataTypeInfo(slot).Name)) {
                    return false;
                }
            } else if (!target.Column->ParseNestedValue(element.value_unsafe(), node.Values[id], status, target.Type, target.Optional)) {
                return false;
            }
            if (status.IsFail()) {
                return false;
            }
        }
        return FinishJson(node, raw);
    }

    static bool Transfer(TEdge& edge, TNode& parent, std::string_view key = {}) {
        for (size_t i = 0; i < edge.Bindings.size(); ++i) {
            auto binding = edge.Bindings[i];
            auto& target = parent.Targets[binding.Parent];
            auto& value = edge.Node->Values[i];
            switch (target.Type->GetKind()) {
                case TKind::List:
                    parent.Lists[binding.Parent]->Add(std::move(value));
                    // This builder copies despite accepting an rvalue reference.
                    value.Clear();
                    break;
                case TKind::Dict: {
                    auto keyType = AS_TYPE(NKikimr::NMiniKQL::TDictType, target.Type)->GetKeyType();
                    auto slot = *AS_TYPE(NKikimr::NMiniKQL::TDataType, keyType)->GetDataSlot();
                    // Own the decoded key before any further simdjson operation.
                    TValue parsedKey = NKikimr::NMiniKQL::ValueFromString(slot, key);
                    parent.Dictionaries[binding.Parent].emplace_back(std::move(parsedKey), std::move(value));
                    break;
                }
                default:
                    const_cast<TValue&>(parent.Values[binding.Parent].GetElements()[binding.Slot]) = std::move(value);
                    break;
            }
        }
        return true;
    }

    bool Decode(TNode& node, simdjson::ondemand::value value) {
        simdjson::ondemand::json_type jsonType;
        if (value.type().get(jsonType)) {
            return false;
        }
        if (jsonType == simdjson::ondemand::json_type::null) {
            for (size_t id = 0; id < node.Targets.size(); ++id) {
                const auto& target = node.Targets[id];
                if (target.IsJson() && target.TopLevel) {
                    const auto raw = value.raw_json_token();
                    if (!NYql::NDom::IsValidJson(raw)) {
                        return false;
                    }
                    node.Values[id] = NKikimr::NMiniKQL::MakeString(raw);
                } else if (target.Optional) {
                    node.Values[id].Clear();
                } else {
                    return false;
                }
            }
            return true;
        }
        if (node.Typed.empty()) {
            std::string_view raw;
            return !value.raw_json().get(raw) && FinishJson(node, raw);
        }
        if (node.Direct) {
            const auto id = node.Typed.front();
            const auto& target = node.Targets[id];
            TStatus status = TStatus::Success();
            std::string_view raw;
            if (target.Type->IsData()) {
                raw = value.raw_json_token();
                const auto slot = *AS_TYPE(NKikimr::NMiniKQL::TDataType, target.Type)->GetDataSlot();
                if (!target.Column->ParseDataType(
                        value, node.Values[id], status, slot, target.Optional, NYql::NUdf::GetDataTypeInfo(slot).Name)) {
                    return false;
                }
            } else if (!target.Column->ParseNestedValue(
                           value, node.Values[id], status, target.Type, target.Optional, node.Json.empty() ? nullptr : &raw)) {
                return false;
            }
            return status.IsSuccess() && FinishJson(node, raw);
        }
        if (node.Kind == TKind::Variant || (node.Kind == TKind::Data && !node.SamePrimitive)) {
            return ReplayLeaf(node, value);
        }
        if (node.Kind == TKind::Data) {
            const auto first = node.Typed.front();
            const auto& target = node.Targets[first];
            const auto raw = value.raw_json_token();
            const auto slot = *AS_TYPE(NKikimr::NMiniKQL::TDataType, target.Type)->GetDataSlot();
            TStatus status = TStatus::Success();
            if (!target.Column->ParseDataType(
                    value, node.Values[first], status, slot, target.Optional, NYql::NUdf::GetDataTypeInfo(slot).Name)) {
                return false;
            }
            if (status.IsFail()) {
                return false;
            }
            for (auto id : node.Typed) {
                if (id == first) {
                    continue;
                }
                const auto& parsed = node.Values[first];
                if (parsed.IsString()) {
                    node.Values[id] = NKikimr::NMiniKQL::MakeString(parsed.AsStringRef());
                } else {
                    node.Values[id] = parsed;
                }
            }
            return FinishJson(node, raw);
        }
        auto* factory = node.Targets[node.Typed.front()].Column->HolderFactory;
        node.Lists.resize(node.Targets.size());
        node.Dictionaries.resize(node.Targets.size());
        for (auto id : node.Typed) {
            auto type = node.Targets[id].Type;
            if (type->GetKind() == TKind::List) {
                node.Lists[id] = factory->NewList();
            } else if (type->GetKind() != TKind::Dict) {
                size_t count = type->GetKind() == TKind::Struct ? AS_TYPE(NKikimr::NMiniKQL::TStructType, type)->GetMembersCount()
                                                                : AS_TYPE(NKikimr::NMiniKQL::TTupleType, type)->GetElementsCount();
                TValue* elements;
                node.Values[id] = factory->CreateDirectArrayHolder(count, elements);
            }
        }
        std::string_view raw;
        if (node.Kind == TKind::Struct) {
            simdjson::ondemand::object object;
            if (value.get_object().get(object)) {
                return false;
            }
            for (auto field : object) {
                std::string_view key;
                if (ExtractJsonKey(field, key)) {
                    return false;
                }
                auto found = node.Members.find(key);
                auto& edge = found == node.Members.end() ? node.Wildcard : found->second;
                if (!edge.Node) {
                    continue;
                }
                // Dict key decoding must precede recursive reads, which may reuse
                // simdjson's string buffer. Store an owned key only for dict nodes.
                const TParserString ownedKey = node.Wildcard.Node ? TParserString(key) : TParserString();
                simdjson::ondemand::value child;
                if (field.value().get(child) || !Decode(*edge.Node, child)) {
                    return false;
                }
                Transfer(edge, node, node.Wildcard.Node ? std::string_view(ownedKey) : std::string_view());
            }
            if (!node.Json.empty() && object.raw_json().get(raw)) {
                return false;
            }
            for (auto id : node.Typed) {
                const auto& target = node.Targets[id];
                if (target.Type->GetKind() == TKind::Dict) {
                    NKikimr::NMiniKQL::TKeyTypes keyTypes;
                    bool tuple, encoded, hash;
                    auto keyType = AS_TYPE(NKikimr::NMiniKQL::TDictType, target.Type)->GetKeyType();
                    GetDictionaryKeyTypes(keyType, keyTypes, tuple, encoded, hash);
                    auto& entries = node.Dictionaries[id];
                    node.Values[id] = factory->CreateDirectHashedDictHolder([&](auto& map) {
                        for (auto& [key, payload] : entries) {
                            map.emplace(std::move(key), std::move(payload));
                        }
                    }, keyTypes, false, true, nullptr, nullptr, nullptr);
                    entries.clear();
                } else {
                    auto type = AS_TYPE(NKikimr::NMiniKQL::TStructType, target.Type);
                    for (size_t slot = 0; slot < type->GetMembersCount(); ++slot) {
                        if (!type->GetMemberType(slot)->IsOptional() && !node.Values[id].GetElements()[slot]) {
                            return false;
                        }
                    }
                }
            }
        } else {
            simdjson::ondemand::array array;
            if (value.get_array().get(array)) {
                return false;
            }
            size_t index = 0;
            for (auto element : array) {
                auto& edge = index < node.Elements.size() ? node.Elements[index] : node.Wildcard;
                ++index;
                if (!edge.Node) {
                    continue;
                }
                simdjson::ondemand::value child;
                if (element.get(child) || !Decode(*edge.Node, child)) {
                    return false;
                }
                Transfer(edge, node);
            }
            if (!node.Json.empty() && array.raw_json().get(raw)) {
                return false;
            }
            for (auto id : node.Typed) {
                auto type = node.Targets[id].Type;
                if (type->GetKind() == TKind::List) {
                    node.Values[id] = node.Lists[id]->Build();
                    node.Lists[id].Reset();
                } else {
                    auto tuple = AS_TYPE(NKikimr::NMiniKQL::TTupleType, type);
                    for (size_t slot = index; slot < tuple->GetElementsCount(); ++slot) {
                        if (!tuple->GetElementType(slot)->IsOptional()) {
                            return false;
                        }
                    }
                }
            }
        }
        return FinishJson(node, raw);
    }

private:
    // All destruction runs while TJsonParser's allocator is bound.
    std::unique_ptr<TNode> Root;
    size_t MetadataSize = 0;
    const bool AllowMixed;
    TJsonReplayState& Replay;
    size_t CompiledNodes = 0;
    size_t CompiledTargets = 0;
};

class TJsonParser: public TTopicParserBase {
public:
    using TBase = TTopicParserBase;
    using TPtr = TIntrusivePtr<TJsonParser>;

    static constexpr ui64 NUMBER_ROWS_LIMIT = 1000;
    static_assert(NUMBER_ROWS_LIMIT <= Max<uint16_t>());

    TJsonParser(IParsedDataConsumer::TPtr consumer, const TJsonParserConfig& config, const TCountersDesc& counters)
        : TBase(std::move(consumer), __LOCATION__, config.FunctionRegistry, counters, config.MemoryQuotaManager, "JsonParserAlloc")
        , Config(config)
        , MaxNumberRows(CalculateMaxNumberRows())
        , LogPrefix("TJsonParser: ")
        , ColumnIndexMemory(config.MemoryQuotaManager, "ColumnIndexMemory", counters.ReadGroupSubgroup)
        , SimdJsonMemory(config.MemoryQuotaManager, "SimdJsonMemory", counters.ReadGroupSubgroup)
        , Buffer(Alloc)
        , Counters(counters.CountersSubgroup)
        , ReadGroupCounters(counters.ReadGroupSubgroup)
        , PartitionParsingErrors(Counters->GetCounter("ParsingErrors", true))
        , ReadGroupParsingErrors(counters.ReadGroupSubgroup->GetCounter("JsonParsingErrors", true))
    {
        Parser.threaded = false;
    }

    TStatus Init() {
        const TGuard<NKikimr::NMiniKQL::TScopedAlloc> guard(Alloc);
        FillColumnsBuffers();
        Buffer.Reserve(Config.BatchSize, MaxNumberRows);

        YDB_LOG_INFO("JsonParser was created",
            {"logPrefix", LogPrefix},
            {"activeImplementationName", simdjson::get_active_implementation()->name()},
            {"activeImplementationDescription", simdjson::get_active_implementation()->description()},
            {"skipErrors", Config.SkipErrors},
            {"batchSize", Config.BatchSize},
            {"latencyLimit", Config.LatencyLimit},
            {"bufferCellCount", Config.BufferCellCount},
            {"maxNumberRows", MaxNumberRows});
        return InitColumnsParsers();
    }

    ~TJsonParser() override {
        with_lock(Alloc) {
            // Release capacities here: member destructors run after this guard.
            ColumnsIndex.clear();
            Projections.clear();
            decltype(ColumnFailures)().swap(ColumnFailures);
            FailureMemory.reset();
            Replay.reset();
            decltype(Columns)().swap(Columns);
            decltype(ParsedValues)().swap(ParsedValues);
            decltype(ParsedValuesBuffer)().swap(ParsedValuesBuffer);
            decltype(ParsedRowsIdxBuffer)().swap(ParsedRowsIdxBuffer);
            decltype(OutputOffsets)().swap(OutputOffsets);
        }
    }

    TStatus InitColumnsParsers() {
        const TGuard<NKikimr::NMiniKQL::TScopedAlloc> guard(Alloc);
        const auto& consumerColumns = Consumer->GetColumns();

        const std::span parsedRowsIdxSpan(ParsedRowsIdxBuffer);

        ReportColumnErrors = Consumer->SupportsColumnErrors();
        NonOptionalColumnsCount = 0;
        for (ui64 i = 0; i < consumerColumns.size(); ++i) {
            const auto& name = consumerColumns[i].Name;
            const auto& typeYson = consumerColumns[i].TypeYson;
            auto typeStatus = ParseTypeYson(typeYson);
            if (typeStatus.IsFail()) {
                return TStatus(typeStatus).AddParentIssue(TStringBuilder() << "Failed to parse column '" << name << "' type " << typeYson);
            }

            if (auto status = Columns[i].InitParser(name, typeYson, parsedRowsIdxSpan.subspan(i * RowCapacity, RowCapacity),
                    typeStatus.DetachResult(), Config.SkipErrors, Config.StructuredParsing ? HolderFactory.get() : nullptr);
                status.IsFail()) {
                return status.AddParentIssue(TStringBuilder() << "Failed to create parser for column '" << name << "' with type " << typeYson);
            }
            if (!Columns[i].GetIsOptional()) {
                ++NonOptionalColumnsCount;
            }
        }

        if (Config.UseSharedProjections) {
            size_t metadata = 0;
            for (const auto& [name, ids] : ColumnsIndex) {
                if (ids.size() > 1) {
                    if (!Replay) {
                        Replay = std::make_unique<TJsonReplayState>(Config.MemoryQuotaManager, ReadGroupCounters);
                    }
                    auto plan = std::make_unique<TSharedJsonProjection>(Columns, ids, *Replay, Config.UseMixedProjections, ReadGroupCounters);
                    metadata += plan->GetMetadataSize() + sizeof(decltype(Projections)::value_type);
                    if (!ProjectionPlanMemory) {
                        ProjectionPlanMemory =
                            std::make_unique<TMemoryQuota>(Config.MemoryQuotaManager, "JsonProjectionPlanMemory", ReadGroupCounters);
                    }
                    ProjectionPlanMemory->Reserve(metadata);
                    Projections.emplace(name, std::move(plan));
                }
            }
        }
        return TStatus::Success();
    }

public:
    void ParseRecords(const std::vector<TMessageStreamRecord>& records) override {
        YDB_LOG_TRACE("Add messages to parse",
            {"logPrefix", LogPrefix},
            {"messages", records.size()});

        Y_ENSURE(!Buffer.Finished, "Cannot parse messages with finished buffer");
        for (auto record = records.begin(); record != records.end();) {
            // Topic restarts normally flush the parser. Also split at a rewind
            // here so offset-based client selection always sees a sorted batch.
            if (Buffer.IsReady() && Buffer.Offsets.back() > record->Id.Offset) {
                ParseBuffer();
            }
            with_lock(Alloc) {
                do {
                    Buffer.AddRecord(*record++);
                } while (record != records.end() && Buffer.NumberValues < MaxNumberRows && Buffer.GetSize() < Config.BatchSize &&
                         Buffer.Offsets.back() <= record->Id.Offset);
            }
            if (Buffer.IsReady() && (Buffer.NumberValues >= MaxNumberRows || Buffer.GetSize() >= Config.BatchSize)) {
                ParseBuffer();
            }
        }

        if (Buffer.IsReady()) {
            if (!Config.LatencyLimit) {
                ParseBuffer();
            } else {
                YDB_LOG_TRACE("Collecting data to parse, skip parsing",
                    {"logPrefix", LogPrefix},
                    {"currentBufferSize", Buffer.GetSize()});
            }
        }
    }

    void Refresh(bool force) override {
        TBase::Refresh(force);

        if (!Buffer.IsReady()) {
            return;
        }

        const auto creationDuration = TInstant::Now() - Buffer.CreationStartTime;
        if (force || creationDuration > Config.LatencyLimit) {
            ParseBuffer();
        } else {
            YDB_LOG_TRACE("Refresh, skip parsing",
                {"logPrefix", LogPrefix},
                {"bufferCreationDuration", creationDuration});
        }
    }

    TStatus ChangeConsumer(IParsedDataConsumer::TPtr consumer) override {
        Refresh(true);

        if (auto status = TBase::ChangeConsumer(std::move(consumer)); status.IsFail()) {
            return status;
        }

        MaxNumberRows = CalculateMaxNumberRows();
        FillColumnsBuffers();
        YDB_LOG_DEBUG("Parser columns count changed",
            {"logPrefix", LogPrefix},
            {"columns", Columns.size()},
            {"consumerColumns", Consumer->GetColumns().size()});

        return InitColumnsParsers();
    }

    std::span<const ui64> GetOffsets() const override {
        return OutputOffsets;
    }

    std::optional<ui64> GetLastMessageOffset() const override {
        return Buffer.Offsets.empty() ? std::nullopt : std::optional<ui64>(Buffer.Offsets.back());
    }

    TValueStatus<std::span<NYql::NUdf::TUnboxedValue>> GetParsedColumn(ui64 columnId) override {
        if (ReportColumnErrors && !Config.SkipErrors && !ColumnFailures.empty() && !ColumnFailures[columnId].empty()) {
            return *ColumnFailures[columnId].front().Status;
        }
        if (auto status = Columns[columnId].GetStatus(); !Config.SkipErrors && status.IsFail()) {
            return status;
        }
        return ParsedValues[columnId].first(OutputOffsets.size());
    }

    TValueStatus<TParsedColumnView> GetParsedColumnView(ui64 columnId) override {
        if (!ReportColumnErrors) {
            return ITopicParser::GetParsedColumnView(columnId);
        }
        return TParsedColumnView{ ParsedValues[columnId].first(OutputOffsets.size()),
            ColumnFailures.empty() ? std::span<const TColumnFailure>() : std::span<const TColumnFailure>(ColumnFailures[columnId]) };
    }

protected:
    TStatus DoParsing() override {
        Y_ENSURE(Buffer.IsReady(), "Nothing to parse");
        Y_ENSURE(Buffer.NumberValues <= MaxNumberRows, "Too many values to parse");

        SimdJsonMemory.Reserve(EstimateSimdJsonMemory(Buffer.GetSize()));
        auto [values, size] = Buffer.Finish();
        OutputOffsets.clear();
        ParsingFailedRowCount = 0;

        UseSharedProjections = Config.UseSharedProjections;
        ProjectionFailed = false;
        CollectColumnErrors = false;
        auto parse = [&]() -> TStatus {
            if (Buffer.NumberValues == 1 || ParseDocuments(values, size, Buffer.Offsets.front(), true).IsFail()) {
                if (ProjectionFailed) {
                    return TStatus::Success();
                }
                ClearParsedData();
                for (size_t messageId = 0; messageId < Buffer.NumberValues; ++messageId) {
                    const size_t begin = Buffer.MessageOffsets[messageId];
                    const size_t end = Buffer.MessageOffsets[messageId + 1];
                    if (auto status = ParseDocuments(values + begin, end - begin, Buffer.Offsets[messageId]); status.IsFail()) {
                        return status;
                    }
                }
            }

            return TStatus::Success();
        };
        auto status = parse();
        if (ProjectionFailed) {
            // No callbacks or counters have been published. Replay the original
            // batch, preserving message recovery and collecting failures if requested.
            for (auto& [name, plan] : Projections) {
                plan->Clear();
            }
            ClearParsedData();
            UseSharedProjections = false;
            CollectColumnErrors = ReportColumnErrors;
            ProjectionFailed = false;
            status = parse();
        }
        if (status.IsFail()) {
            return status;
        }

        if (ParsingFailedRowCount) {
            PartitionParsingErrors->Add(ParsingFailedRowCount);
            ReadGroupParsingErrors->Add(ParsingFailedRowCount);
        }
        if (!CollectColumnErrors) {
            for (auto& column : Columns) {
                column.ValidateNumberValues(OutputOffsets.size(), GetOffsets());
            }
        }
        return TStatus::Success();
    }

    void ClearBuffer() override {
        // Commit can fail after Decode succeeds (for example during debug
        // ownership validation). Release outputs not yet transferred as well.
        for (auto& [name, plan] : Projections) {
            plan->ClearPending();
        }
        ClearParsedData();
        Buffer.Clear();
        if (!HasAlternatives) {
            Replay.reset();
        }
    }

private:
    // Unlike ClearBuffer(), preserve the input for a per-message retry.
    void ClearParsedData() {
        for (size_t i = 0; i < Columns.size(); ++i) {
            auto& parsedColumn = ParsedValues[i];

            auto& column = Columns[i];
            const auto parsedRows = column.GetParsedRows();
            const auto parsedRowsCount = column.GetParsedRowsCount();
            for (size_t rowId = 0; rowId < parsedRowsCount; ++rowId) {
                Y_DEBUG_ABORT_UNLESS(column.ValidateObjectRefs(parsedColumn[parsedRows[rowId]]));
                ClearObject(parsedColumn[parsedRows[rowId]]);
            }

            column.ClearParsedRows();
        }

        OutputOffsets.clear();
        decltype(ColumnFailures)().swap(ColumnFailures);
        FailureMemory.reset();
        FailureBytes = 0;
        ParsingFailedRowCount = 0;
    }

private:
    template <class TMakeStatus>
    void AddColumnFailure(size_t columnId, size_t rowId, TMakeStatus makeStatus) {
        if (ColumnFailures.empty()) {
            ColumnFailures.resize(Columns.size());
        }
        if (Config.SkipErrors) {
            ColumnFailures[columnId].push_back({ rowId, nullptr });
            return;
        }
        auto status = makeStatus();
        if (!FailureMemory) {
            FailureMemory = std::make_unique<TMemoryQuota>(Config.MemoryQuotaManager, "JsonColumnFailureMemory", ReadGroupCounters);
        }
        // Vectors use the parser allocator. Reserve separately for diagnostics'
        // issue trees/strings, which do not; include conservative fixed overhead.
        FailureBytes += 2 * status.GetErrorMessage().size() + 256;
        FailureMemory->Reserve(FailureBytes);
        ColumnFailures[columnId].push_back({ rowId, std::make_unique<TStatus>(std::move(status)) });
    }

    // In batch mode every document must fit within its original message.
    // The isolated mode is also the fallback for malformed batches, preserving
    // error diagnostics and SkipErrors recovery at topic message boundaries.
    TStatus ParseDocuments(const char* values, size_t size, ui64 offset, bool batch = false) {
        auto parsingError = [&](const TString& message) {
            return TStatus::Fail(EStatusId::BAD_REQUEST, TStringBuilder()
                                                             << "Failed to parse json message for offset " << offset << ", " << message
                                                             << " Current data batch: " << TruncateString(std::string_view(values, size)));
        };
        auto handleError = [&](TStatus status) {
            if (UseSharedProjections) {
                ProjectionFailed = true;
                return status;
            }
            if (!batch && Config.SkipErrors) {
                ++ParsingFailedRowCount;
                return TStatus::Success();
            }
            return status;
        };

        const auto isJsonWhitespace = [](char c) {
            return c == ' ' || c == '\t' || c == '\r' || c == '\n';
        };
        // Empty and whitespace-only messages are valid inputs with no rows.
        // They must not increment parsing error counters, even with SkipErrors.
        if (std::all_of(values, values + size, isJsonWhitespace)) {
            return TStatus::Success();
        }

        size_t expectedMessages = 0;
        if (batch) {
            for (size_t messageId = 0; messageId < Buffer.NumberValues; ++messageId) {
                const size_t begin = Buffer.MessageOffsets[messageId];
                const size_t end = Buffer.MessageOffsets[messageId + 1];
                if (!std::all_of(values + begin, values + end, isJsonWhitespace)) {
                    ++expectedMessages;
                }
            }
        }

        simdjson::ondemand::document_stream documents;
        CHECK_JSON_ERROR(Parser.iterate_many(values, size, std::max(size, simdjson::ondemand::MINIMAL_BATCH_SIZE)).get(documents)) {
            return handleError(parsingError(TStringBuilder() << "json documents was corrupted: " << simdjson::error_message(error)));
        }

        size_t numberDocuments = 0;
        size_t messageId = 0;
        size_t numberMessages = 0;
        size_t lastMessageId = Buffer.NumberValues;
        for (auto it = documents.begin(); it != documents.end(); ++it) {
            auto document = *it;
            CHECK_JSON_ERROR(document.error()) {
                return handleError(parsingError(TStringBuilder() << "json document was corrupted: " << simdjson::error_message(error)));
            }
            simdjson::ondemand::json_type type;
            {
                CHECK_JSON_ERROR(document.type().get(type)) {
                    return handleError(parsingError(simdjson::error_message(error)));
                }
            }
            if (batch && type != simdjson::ondemand::json_type::object && type != simdjson::ondemand::json_type::array) {
                return parsingError("expected json object or array");
            }
            if (batch) {
                const char* location = nullptr;
                {
                    CHECK_JSON_ERROR(document.current_location().get(location)) {
                        return parsingError(simdjson::error_message(error));
                    }
                }
                const size_t start = location - values;
                while (messageId + 1 < Buffer.NumberValues && start >= Buffer.MessageOffsets[messageId + 1]) {
                    ++messageId;
                }
                offset = Buffer.Offsets[messageId];
                const size_t end = Buffer.MessageOffsets[messageId + 1];
                // source() includes the closing brace/bracket; inspect it before
                // consuming any fields. current_index() alone is insufficient:
                // the first document's index may include leading whitespace.
                const auto source = it.source();
                const size_t sourceBegin = source.data() - values;
                if (start < Buffer.MessageOffsets[messageId] || start >= end || sourceBegin > end || source.size() > end - sourceBegin) {
                    return parsingError("json document crosses message boundary");
                }
                if (lastMessageId != messageId) {
                    ++numberMessages;
                    lastMessageId = messageId;
                }
            }
            ++numberDocuments;
            bool stopMessage = false;
            auto parseObject = [&](simdjson::simdjson_result<simdjson::ondemand::object> object) -> TStatus {
                CHECK_JSON_ERROR(object.error()) {
                    stopMessage = true;
                    return handleError(parsingError(simdjson::error_message(error)));
                }
                const size_t rowId = OutputOffsets.size();
                EnsureRowCapacity(rowId + 1);
                size_t parsedNonOptional = 0;
                bool skipRow = false;
                bool unrecoverableColumnError = false;
                for (auto item : object) {
                    std::string_view name;   // fragile; don't use after any other simdjson call
                    CHECK_JSON_ERROR(ExtractJsonKey(item, name)) {
                        ClearRowBuffer(rowId);
                        stopMessage = true;
                        return handleError(parsingError(TStringBuilder() << "json item was corrupted: " << simdjson::error_message(error)));
                    }
                    const auto it = ColumnsIndex.find(name);
                    if (it == ColumnsIndex.end()) {
                        continue;
                    }
                    const auto& columnIds = it->second;
                    if (std::all_of(columnIds.begin(), columnIds.end(), [&](size_t columnId) {
                            return Columns[columnId].HasParsedRow(rowId);
                        })) {
                        // Ignore duplicate keys before copying or allocating replay storage.
                        continue;
                    }
                    auto parseColumn = [&](size_t columnId, simdjson::ondemand::value jsonValue) {
                        auto& column = Columns[columnId];
                        auto& value = ParsedValues[columnId][rowId];
                        const bool valueWasSet = bool(value);
                        const bool success = column.ParseJsonValue(offset, rowId, jsonValue, value, CollectColumnErrors);
                        if (!success && CollectColumnErrors) {
                            AddColumnFailure(columnId, rowId, [&] {
                                auto status = column.GetStatus();
                                if (status.IsSuccess()) {
                                    status = TStatus::Fail(EStatusId::BAD_REQUEST, "Failed to decode column value");
                                }
                                return status;
                            });
                            ClearObject(value);
                        }
                        if (!column.GetIsOptional() && !valueWasSet) {
                            ++parsedNonOptional;
                        }
                        skipRow |= Config.SkipErrors && !success;
                        return success;
                    };
                    bool success = true;
                    if (Y_LIKELY(columnIds.size() == 1 && !CollectColumnErrors)) {
                        success = parseColumn(columnIds.front(), item.value());
                    } else if (UseSharedProjections) {
                        auto& projection = *Projections.at(it->first);
                        if (!projection.Parse(item.value())) {
                            ProjectionFailed = true;
                            return TStatus::Fail(EStatusId::INTERNAL_ERROR, "Retry shared projection with legacy parser");
                        }
                        for (size_t i = 0; i < columnIds.size(); ++i) {
                            const auto columnId = columnIds[i];
                            Columns[columnId].CommitProjection(rowId, projection.Take(i), ParsedValues[columnId][rowId]);
                            if (!Columns[columnId].GetIsOptional()) {
                                ++parsedNonOptional;
                            }
                        }
                    } else {
                        // Consume the source value once. Each typed projection gets a fresh
                        // iterator from a separate parser, so a failed projection cannot
                        // abandon the outer document or prevent the other types from parsing.
                        auto replayError = [&](simdjson::error_code error) {
                            ClearRowBuffer(rowId);
                            stopMessage = true;
                            return handleError(parsingError(simdjson::error_message(error)));
                        };
                        std::string_view rawJson;
                        if (const auto error = item.value().raw_json().get(rawJson); error) {
                            return replayError(error);
                        }
                        if (!Replay) {
                            Replay = std::make_unique<TJsonReplayState>(Config.MemoryQuotaManager, ReadGroupCounters);
                        }
                        const size_t replaySize = rawJson.size() + 2;
                        Replay->Memory.Reserve(EstimateSimdJsonMemory(replaySize));
                        Replay->Buffer.resize(replaySize + simdjson::SIMDJSON_PADDING);
                        Replay->Buffer[0] = '[';
                        std::copy(rawJson.begin(), rawJson.end(), Replay->Buffer.begin() + 1);
                        Replay->Buffer[replaySize - 1] = ']';
                        simdjson::ondemand::document replayDocument;
                        bool indexed = false;
                        for (const size_t columnId : columnIds) {
                            if (indexed && replayDocument.is_alive()) {
                                // Reuse stage 1's structural index; all previous value wrappers
                                // have left scope before resetting the string and token cursors.
                                replayDocument.rewind();
                            } else {
                                // A fatal projection error may abandon the iterator. Re-index
                                // only in that case, so later projections still get a fresh view.
                                if (const auto error =
                                        Replay->Parser.iterate(Replay->Buffer.data(), replaySize, Replay->Buffer.size()).get(replayDocument);
                                    error) {
                                    return replayError(error);
                                }
                                indexed = true;
                            }
                            simdjson::ondemand::array replayArray;
                            if (const auto error = replayDocument.get_array().get(replayArray); error) {
                                return replayError(error);
                            }
                            auto replayValue = *replayArray.begin();
                            if (const auto error = replayValue.error(); error) {
                                return replayError(error);
                            }
                            const bool decoded = parseColumn(columnId, replayValue.value_unsafe());
                            // The outer iterator only skipped this slice. On the first
                            // failed conversion validate its syntax independently, even
                            // if the replay iterator is still alive.
                            if (CollectColumnErrors && success && !decoded && !NYql::NDom::IsValidJson(rawJson)) {
                                ClearRowBuffer(rowId);
                                stopMessage = true;
                                return handleError(parsingError("invalid JSON in replayed field"));
                            }
                            success &= decoded;
                        }
                    }
                    if (!success && ReportColumnErrors && !CollectColumnErrors) {
                        ProjectionFailed = true;
                        return TStatus::Fail(EStatusId::INTERNAL_ERROR, "Retry with row-level column failures");
                    }
                    simdjson::ondemand::document& parsedDocument = document.value_unsafe();
                    if (!success && !parsedDocument.is_alive()) {
                        // Preserve the column diagnostic, but never continue an
                        // ondemand stream after its iterator has been abandoned.
                        unrecoverableColumnError = true;
                        break;
                    }
                }
                if (ReportColumnErrors && parsedNonOptional != NonOptionalColumnsCount) {
                    if (!CollectColumnErrors) {
                        ProjectionFailed = true;
                        return TStatus::Fail(EStatusId::INTERNAL_ERROR, "Retry with missing-field failures");
                    }
                    for (size_t id = 0; id < Columns.size(); ++id) {
                        if (!Columns[id].GetIsOptional() && !Columns[id].HasParsedRow(rowId)) {
                            AddColumnFailure(id, rowId, [&] {
                                const auto& schema = Consumer->GetColumns()[id];
                                return TStatus::Fail(EStatusId::PRECONDITION_FAILED,
                                    TStringBuilder() << "Missing non optional column '" << schema.Name << "' with type " << schema.TypeYson
                                                     << " at offset " << offset);
                            });
                            skipRow = true;
                        }
                    }
                }
                if (CollectColumnErrors) {
                    if (Config.SkipErrors && skipRow) {
                        ++ParsingFailedRowCount;
                    }
                } else if (Config.SkipErrors && (skipRow || parsedNonOptional != NonOptionalColumnsCount)) {
                    ClearRowBuffer(rowId);
                    ++ParsingFailedRowCount;
                    if (unrecoverableColumnError) {
                        stopMessage = true;
                        return TStatus::Success();
                    }
                    return TStatus::Success();
                }
                OutputOffsets.push_back(offset);
                if (unrecoverableColumnError) {
                    stopMessage = true;
                    return TStatus::Success();
                }
                return TStatus::Success();
            };

            if (type == simdjson::ondemand::json_type::array) {
                for (auto element : document.get_array()) {
                    CHECK_JSON_ERROR(element.error()) {
                        return handleError(parsingError(simdjson::error_message(error)));
                    }
                    auto status = parseObject(element.get_object());
                    if (status.IsFail() || stopMessage) {
                        if (batch && stopMessage) {
                            return parsingError("json iterator was abandoned");
                        }
                        return status;
                    }
                }
            } else {
                auto status = parseObject(document.get_object());
                if (status.IsFail() || stopMessage) {
                    if (batch && stopMessage) {
                        return parsingError("json iterator was abandoned");
                    }
                    return status;
                }
            }
        }

        if (const auto truncatedBytes = documents.truncated_bytes()) {
            return handleError(parsingError(TStringBuilder() << "json batch truncated bytes: " << truncatedBytes));
        }
        if (batch && numberMessages != expectedMessages) {
            return parsingError("message without a complete json document");
        }
        if (!numberDocuments) {
            return handleError(parsingError("expected at least one json object, got empty message"));
        }
        return TStatus::Success();
    }

    void EnsureRowCapacity(size_t required) {
        if (required <= RowCapacity) {
            return;
        }
        const size_t capacity = std::max(required, 2 * RowCapacity);
        // Allocate both buffers before moving values: a quota failure must leave
        // the old spans and object references intact for ClearBuffer().
        TParserVector<NYql::NUdf::TUnboxedValue> values(Columns.size() * capacity);
        TParserVector<size_t> rows(Columns.size() * capacity);
        OutputOffsets.reserve(capacity);
        for (size_t columnId = 0; columnId < Columns.size(); ++columnId) {
            for (size_t rowId = 0; rowId < RowCapacity; ++rowId) {
                values[columnId * capacity + rowId] = std::move(ParsedValues[columnId][rowId]);
            }
            const auto oldRows = Columns[columnId].GetParsedRows();
            std::copy_n(oldRows.begin(), Columns[columnId].GetParsedRowsCount(), rows.begin() + columnId * capacity);
        }
        ParsedValuesBuffer.swap(values);
        ParsedRowsIdxBuffer.swap(rows);
        RowCapacity = capacity;
        for (size_t columnId = 0; columnId < Columns.size(); ++columnId) {
            ParsedValues[columnId] = std::span(ParsedValuesBuffer).subspan(columnId * capacity, capacity);
            Columns[columnId].SetParsedRows(std::span(ParsedRowsIdxBuffer).subspan(columnId * capacity, capacity));
        }
    }

    void ClearRowBuffer(size_t outputRowId) {
        for (auto& failures : ColumnFailures) {
            if (!failures.empty() && failures.back().Row == outputRowId) {
                failures.pop_back();
            }
        }

        for (size_t columnId = 0; columnId < Columns.size(); ++columnId) {
            if (Columns[columnId].ClearParsedRow(outputRowId)) {
                Y_DEBUG_ABORT_UNLESS(Columns[columnId].ValidateObjectRefs(ParsedValues[columnId][outputRowId]));
                ClearObject(ParsedValues[columnId][outputRowId]);
            }
        }
    }

    void FillColumnsBuffers() {
        const TGuard<NKikimr::NMiniKQL::TScopedAlloc> guard(Alloc);
        Projections.clear();
        ProjectionPlanMemory.reset();
        const auto& consumerColumns = Consumer->GetColumns();

        if (consumerColumns.size() > ColumnsIndex.size()) {
            constexpr size_t indexSlotSize = sizeof(decltype(ColumnsIndex)::value_type) + 1;
            constexpr size_t indexOverhead = 128;
            ColumnIndexMemory.Reserve(3 * (std::max(ColumnsIndex.capacity(), consumerColumns.size()) + 1) * indexSlotSize + indexOverhead);
        }

        ColumnsIndex.clear();
        ColumnsIndex.reserve(consumerColumns.size());
        for (ui64 i = 0; i < consumerColumns.size(); ++i) {
            ColumnsIndex[std::string_view(consumerColumns[i].Name)].push_back(i);
        }

        HasAlternatives = std::any_of(ColumnsIndex.begin(), ColumnsIndex.end(), [](const auto& group) {
            return group.second.size() > 1;
        });
        if (!HasAlternatives) {
            Replay.reset();
        }

        const auto columns = consumerColumns.size();
        RowCapacity = MaxNumberRows;
        const auto cells = columns * RowCapacity;
        ParsedValuesBuffer.resize(cells);
        ParsedRowsIdxBuffer.resize(cells);
        Columns.resize(columns);
        if (MaxNumberRows > OutputOffsets.capacity()) {
            OutputOffsets.reserve(std::max<size_t>(MaxNumberRows, 2 * OutputOffsets.capacity()));
        }
        const std::span valuesBufferSpan(ParsedValuesBuffer);

        ParsedValues.resize(consumerColumns.size());
        for (ui64 i = 0; i < consumerColumns.size(); ++i) {
            ParsedValues[i] = valuesBufferSpan.subspan(i * RowCapacity, RowCapacity);
        }
    }

    ui16 CalculateMaxNumberRows() const {
        return std::min((Config.BufferCellCount - 1) / Consumer->GetColumns().size() + 1, NUMBER_ROWS_LIMIT);
    }

private:
    const TJsonParserConfig Config;
    ui16 MaxNumberRows = 0;
    size_t RowCapacity = 0;
    const TString LogPrefix;

    TMemoryQuota ColumnIndexMemory;
    TMemoryQuota SimdJsonMemory;
    std::unique_ptr<TMemoryQuota> ProjectionPlanMemory;
    TParserVector<ui64> OutputOffsets = {};
    TParserVector<TColumnParser> Columns;
    TParserVector<size_t> ParsedRowsIdxBuffer;
    absl::flat_hash_map<std::string_view, TParserVector<size_t>> ColumnsIndex;

    absl::flat_hash_map<std::string_view, std::unique_ptr<TSharedJsonProjection>> Projections;
    bool UseSharedProjections = false;
    bool ProjectionFailed = false;
    bool HasAlternatives = false;
    bool ReportColumnErrors = false;
    bool CollectColumnErrors = false;
    TParserVector<TParserVector<TColumnFailure>> ColumnFailures;
    std::unique_ptr<TMemoryQuota> FailureMemory;
    size_t FailureBytes = 0;

    TJsonParserBuffer Buffer;
    simdjson::ondemand::parser Parser;
    std::unique_ptr<TJsonReplayState> Replay;
    TParserVector<NYql::NUdf::TUnboxedValue> ParsedValuesBuffer;
    TParserVector<std::span<NYql::NUdf::TUnboxedValue>> ParsedValues;
    NMonitoring::TDynamicCounterPtr Counters;
    NMonitoring::TDynamicCounterPtr ReadGroupCounters;
    NMonitoring::TDynamicCounters::TCounterPtr PartitionParsingErrors;
    NMonitoring::TDynamicCounters::TCounterPtr ReadGroupParsingErrors;
    ui64 ParsingFailedRowCount = 0;
    ui64 NonOptionalColumnsCount = 0;
};

}   // anonymous namespace

TValueStatus<ITopicParser::TPtr> CreateJsonParser(
    IParsedDataConsumer::TPtr consumer, const TJsonParserConfig& config, const TCountersDesc& counters) {
    TJsonParser::TPtr parser = MakeIntrusive<TJsonParser>(consumer, config, counters);
    if (auto status = parser->Init(); status.IsFail()) {
        return status;
    }

    return ITopicParser::TPtr(parser);
}

TJsonParserConfig CreateJsonParserConfig(const TRowDispatcherSettings::TJsonParserSettings& parserConfig,
    const NKikimr::NMiniKQL::IFunctionRegistry* functionRegistry, bool skipErrors) {
    return {
        .FunctionRegistry = functionRegistry,
        .BatchSize = parserConfig.GetBatchSizeBytes(),
        .LatencyLimit = parserConfig.GetBatchCreationTimeout(),
        .BufferCellCount = parserConfig.GetBufferCellCount(),
        .SkipErrors = skipErrors,
        .StructuredParsing = parserConfig.GetStructuredParsing(),
    };
}

}   // namespace NFq::NRowDispatcher
