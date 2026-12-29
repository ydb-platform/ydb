#include "kqp_explain_format.h"
#include "kqp_explain_context.h"

#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/minikql/mkql_alloc.h>
#include <yql/essentials/minikql/mkql_type_ops.h>
#include <yql/essentials/public/udf/udf_data_type.h>
#include <yql/essentials/types/uuid/uuid.h>

#include <util/charset/utf8.h>
#include <util/string/ascii.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/string/escape.h>

#include <cstring>

namespace NKikimr::NKqp::NExplain {

using namespace NYql;
using namespace NYql::NNodes;

namespace {

std::optional<TString> InternalValueText(NUdf::EDataSlot slot, NUdf::TUnboxedValuePod value) {
    // Keep the conversion's allocations off the caller's allocator, if any.
    NMiniKQL::TScopedAlloc alloc(__LOCATION__);
    const NUdf::TUnboxedValue text = NMiniKQL::ValueToString(slot, value);
    if (!text.HasValue()) {
        return {};
    }
    return TString(text.AsStringRef());
}

template <typename T>
std::optional<TString> BinaryLiteralText(NUdf::EDataSlot slot, TStringBuf bytes) {
    if (bytes.size() != sizeof(T)) {
        return {};
    }
    T value;
    std::memcpy(&value, bytes.data(), sizeof(T));
    const NUdf::TUnboxedValuePod pod(value);
    return NMiniKQL::IsValidValue(slot, pod) ? InternalValueText(slot, pod) : std::nullopt;
}

template <typename T>
std::optional<TString> InternalTzValueText(NUdf::EDataSlot slot, const TExprNode& atom,
    bool (*deserialize)(TStringBuf, T&, ui16&))
{
    T value;
    ui16 timezone;
    if (atom.Flags() & TNodeFlags::BinaryContent) {
        if (!deserialize(atom.Content(), value, timezone)) {
            return {};
        }
    } else {
        const auto content = atom.Content();
        const auto comma = content.find(',');
        if (comma == TStringBuf::npos || !TryFromString(content.SubStr(0, comma), value)) {
            return {};
        }
        const auto id = NMiniKQL::FindTimezoneId(content.SubStr(comma + 1));
        if (!id) {
            return {};
        }
        timezone = *id;
    }
    NUdf::TUnboxedValuePod unboxed(value);
    unboxed.SetTimezoneId(timezone);
    if (!NMiniKQL::IsValidValue(slot, unboxed)) {
        return {};
    }
    return InternalValueText(slot, unboxed);
}

// A literal may hold its raw bytes, and a date or time literal its internal value, e.g. 18262
// for Date 2020-01-01 after constant folding. Print the text it would be written with.
std::optional<TString> LiteralText(const TExprNode::TPtr& node, NUdf::EDataSlot slot, TExplainContext& explain) {
    using NUdf::EDataSlot;
    const auto& atom = node->Head();
    const auto bytes = atom.Content();
    const bool binary = atom.Flags() & TNodeFlags::BinaryContent;
    const auto features = NUdf::GetDataTypeInfo(slot).Features;
    const bool temporal = features & (NUdf::DateType | NUdf::TimeIntervalType | NUdf::TzDateType);
    const bool uuidBytes = slot == EDataSlot::Uuid && bytes.size() == NUuid::UUID_LEN;
    if (!binary && !uuidBytes && (!temporal || NMiniKQL::IsValidStringValue(slot, bytes))) {
        return TString(bytes);
    }

    // Only physical UUIDs and normalized temporal literals need the shared
    // interpreter. Operators, parameters and UDFs retain their expression structure.
    if (uuidBytes || (!binary && temporal && !(features & NUdf::TzDateType))) {
        const auto evaluated = explain.Evaluation().Evaluate(node);
        if (const auto* value = evaluated.GetValue()) {
            if (const auto* scalar = (*value)->GetScalar()) {
                return uuidBytes ? NUuid::UuidBytesToString(scalar->Text()) : InternalValueText(slot, scalar->Data);
            }
        }
        return {};
    }

    // The range interpreter deliberately declines binary numerics and zoned
    // times. Decode these display-only representations with the MiniKQL codecs.
    switch (slot) {
        case EDataSlot::TzDate: return InternalTzValueText(slot, atom, NMiniKQL::DeserializeTzDate);
        case EDataSlot::TzDatetime: return InternalTzValueText(slot, atom, NMiniKQL::DeserializeTzDatetime);
        case EDataSlot::TzTimestamp: return InternalTzValueText(slot, atom, NMiniKQL::DeserializeTzTimestamp);
        case EDataSlot::TzDate32: return InternalTzValueText(slot, atom, NMiniKQL::DeserializeTzDate32);
        case EDataSlot::TzDatetime64: return InternalTzValueText(slot, atom, NMiniKQL::DeserializeTzDatetime64);
        case EDataSlot::TzTimestamp64: return InternalTzValueText(slot, atom, NMiniKQL::DeserializeTzTimestamp64);
        case EDataSlot::Bool:
            if (bytes.size() != 1 || static_cast<ui8>(bytes.front()) > 1) return {};
            return bytes.front() ? "true" : "false";
        case EDataSlot::Int8: return BinaryLiteralText<i8>(slot, bytes);
        case EDataSlot::Uint8: return BinaryLiteralText<ui8>(slot, bytes);
        case EDataSlot::Int16: return BinaryLiteralText<i16>(slot, bytes);
        case EDataSlot::Date:
        case EDataSlot::Uint16: return BinaryLiteralText<ui16>(slot, bytes);
        case EDataSlot::Date32:
        case EDataSlot::Int32: return BinaryLiteralText<i32>(slot, bytes);
        case EDataSlot::Datetime:
        case EDataSlot::Uint32: return BinaryLiteralText<ui32>(slot, bytes);
        case EDataSlot::Interval:
        case EDataSlot::Interval64:
        case EDataSlot::Datetime64:
        case EDataSlot::Timestamp64:
        case EDataSlot::Int64: return BinaryLiteralText<i64>(slot, bytes);
        case EDataSlot::Timestamp:
        case EDataSlot::Uint64: return BinaryLiteralText<ui64>(slot, bytes);
        case EDataSlot::Float: return BinaryLiteralText<float>(slot, bytes);
        case EDataSlot::Double: return BinaryLiteralText<double>(slot, bytes);
        default: return {};
    }
}

// Preserve printable UTF-8. Invalid strings can contain arbitrary bytes.
TString Quote(TStringBuf text, char delimiter) {
    const bool utf8 = IsUtf<StrictUTF8::Yes>(text);
    if (!utf8 && delimiter == '"') {
        return TStringBuilder() << '"' << EscapeC(text) << '"';
    }
    TStringBuilder result;
    result << delimiter;
    size_t begin = 0;
    for (size_t i = 0; i < text.size(); ++i) {
        const auto c = static_cast<unsigned char>(text[i]);
        if (c != delimiter && c != '\\' && c >= 0x20 && c != 0x7f && (utf8 || c < 0x80)) {
            continue;
        }
        result << text.SubStr(begin, i - begin);
        if (c == delimiter) {
            result << (delimiter == '`' ? '`' : '\\') << delimiter;
        } else if (i + 1 < text.size() && IsAsciiHex(text[i + 1])) {
            // EscapeC needs the next digit to avoid an ambiguous escape,
            // e.g. a zero byte followed by '7' must not become "\7".
            result << EscapeC(text.SubStr(i, 2));
            ++i;
        } else {
            result << EscapeC(text.SubStr(i, 1));
        }
        begin = i + 1;
    }
    return result << text.SubStr(begin) << delimiter;
}

bool IsPlainIdentifier(TStringBuf name) {
    if (name.empty() || !(IsAsciiAlpha(name.front()) || name.front() == '_')) return false;
    for (const char c : name) {
        if (!(IsAsciiAlnum(c) || c == '_')) return false;
    }
    return true;
}

} // namespace

TString QuoteText(TStringBuf value) {
    return Quote(value, '"');
}

TString QuoteValue(TStringBuf value) {
    constexpr size_t MaxLiteralBytes = 128;
    if (value.size() <= MaxLiteralBytes) {
        return QuoteText(value);
    }
    // Keep both ends so paths and keys with a common prefix are distinguishable.
    // Examine at most three UTF-8 continuation bytes at either boundary.
    constexpr size_t Prefix = 32;
    constexpr size_t Suffix = 16;
    size_t end = Prefix;
    while (end > Prefix - 3 && (value[end] & 0xc0) == 0x80) {
        --end;
    }
    size_t begin = value.size() - Suffix;
    while (begin < value.size() - Suffix + 3 && (value[begin] & 0xc0) == 0x80) {
        ++begin;
    }
    return TStringBuilder() << QuoteText(value.Head(end)) << "…" << QuoteText(value.SubStr(begin))
        << " (" << value.size() << " bytes)";
}

TString QuoteIdentifier(TStringBuf name) {
    if (!IsPlainIdentifier(name)) return Quote(name, '`');
    // Keywords excluded by id_expr / id_expr_in, plus literals and operators
    // which would be ambiguous in an expression, e.g. `not`.column.
    static constexpr TStringBuf reserved[] = {
        "ALL", "AND", "ANY", "AS", "ASSUME", "ASYMMETRIC", "BETWEEN", "BITCAST", "CASE", "CAST", "COMPACT", "CUBE",
        "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "DISTINCT", "EMPTY_ACTION", "ERASE", "EXCEPT", "EXISTS",
        "FALSE", "FROM", "FULL", "HAVING", "HOP", "IN", "INTERSECT", "IS", "JSON_EXISTS", "JSON_QUERY", "JSON_VALUE", "LIKE", "LIMIT",
        "NOT", "NULL", "OR", "PROCESS", "REDUCE", "RETURN", "RETURNING", "ROLLUP", "SELECT", "STREAM", "SYMMETRIC",
        "TRUE", "UNBOUNDED", "UNION", "WHEN", "WHERE", "WINDOW", "WITHOUT", "XOR",
    };
    for (const auto keyword : reserved) {
        if (AsciiEqualsIgnoreCase(name, keyword)) {
            return Quote(name, '`');
        }
    }
    return TString(name);
}

TString FormatParameter(TStringBuf name) {
    // YQL bind_parameter accepts keywords after '$', including $limit.
    if (name.StartsWith('$')) name.Skip(1);
    if (IsPlainIdentifier(name)) return TStringBuilder() << '$' << name;
    return TStringBuilder() << '$' << Quote(name, '`');
}

TString FormatColumn(const TInfoUnitRegistry& registry, TInfoUnitId id) {
    // A trace binds the reference here, before quoting, so an identifier
    // inside a literal is never rewritten by the column-name switch.
    if (const auto* format = TInfoUnitRegistry::TTraceNameScope::For(registry)) {
        return (*format)(id, false);
    }
    return FormatDisplayColumn(registry, id);
}

TString FormatDisplayColumn(const TInfoUnitRegistry& registry, TInfoUnitId id) {
    const auto name = registry.GetDisplayName(id);
    const auto alias = registry.Get(id).GetAlias();
    if (alias.empty()) {
        return QuoteIdentifier(name);
    }
    // Disambiguation adds a suffix to the column. The alias itself may contain dots.
    return TStringBuilder() << QuoteIdentifier(alias) << "." << QuoteIdentifier(TStringBuf(name).SubStr(alias.size() + 1));
}

bool IsExactIntegerConversion(const TExprNode& input, TStringBuf target) {
    if (!TCoIntegralCtor::Match(&input) || input.ChildrenSize() != 1 || !input.Head().IsAtom()
        || (input.Head().Flags() & TNodeFlags::BinaryContent) || input.Head().Content().size() > 32) {
        return false;
    }
    const auto slot = NUdf::FindDataSlot(target);
    return slot && (NUdf::GetDataTypeInfo(*slot).Features & NUdf::IntegralType)
        && NMiniKQL::IsValidStringValue(*slot, input.Head().Content());
}

std::optional<TString> FormatLiteral(const TExprNode::TPtr& node, TExplainContext& explain) {
    if ((node->IsCallable("Nothing") && node->ChildrenSize() == 1) ||
        (node->IsCallable("Null") && !node->ChildrenSize())) {
        return "NULL";
    }
    if (node->ChildrenSize() != (node->IsCallable("Decimal") ? 3u : 1u) || !node->Head().IsAtom()) {
        return {};
    }
    if (node->IsCallable({"String", "Utf8"})) {
        return QuoteValue(node->Head().Content());
    }
    const auto slot = NUdf::FindDataSlot(node->Content());
    if (!slot) {
        return {};
    }
    // Keep arbitrarily large typed payloads out of the codecs.
    if (node->Head().Content().size() > 4096) {
        return explain.DescribeOpaqueExpression(node);
    }
    const auto value = LiteralText(node, *slot, explain);
    if (!value) {
        return explain.DescribeOpaqueExpression(node);
    }
    if (TCoIntegralCtor::Match(node.Get()) || node->IsCallable({"Float", "Double", "Decimal", "Bool"})) {
        // These are the only unquoted payloads. Validate them with MiniKQL
        // before including their spelling verbatim in an expression.
        if (!NMiniKQL::IsValidStringValue(*slot, *value)) {
            return explain.DescribeOpaqueExpression(node);
        }
        if (node->IsCallable({"Float", "Double"}) && value->find_first_not_of("+-0123456789") == TString::npos) {
            return *value + ".0";
        }
        return value;
    }
    return TStringBuilder() << node->Content() << "(" << QuoteValue(*value) << ")";
}

} // namespace NKikimr::NKqp::NExplain
