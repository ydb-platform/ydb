#include "yql_generic_predicate_pushdown.h"

#include <ydb/core/fq/libs/common/util.h>

#include <ydb/library/sql_identifier/sql_identifier.h>
#include <ydb/library/yql/providers/common/pushdown/collection.h>
#include <ydb/library/yql/providers/generic/connector/api/service/protos/connector.pb.h>

#include <util/stream/str.h>
#include <util/string/cast.h>
#include <util/system/byteorder.h>
#include <util/system/unaligned_mem.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/types/uuid/uuid.h>

namespace NYql {

using namespace NNodes;
using namespace NConnector::NApi;

TString FormatType(const Ydb::Type& type);
TString FormatTypedValue(const Ydb::TypedValue& typedValue);
TString FormatValue(const Ydb::Value& value);
TString FormatNull(const TExpression_TNull&);
TString FormatExpression(const TExpression& expression);
TString FormatArithmeticalExpression(const TExpression_TArithmeticalExpression& expression);
TString FormatNegation(const TPredicate_TNegation& negation);
TString FormatComparison(const TPredicate_TComparison comparison);
TString FormatConjunction(const TPredicate_TConjunction& conjunction);
TString FormatDisjunction(const TPredicate_TDisjunction& disjunction);
TString FormatIsNull(const TPredicate_TIsNull& isNull);
TString FormatIsNotNull(const TPredicate_TIsNotNull& isNotNull);
TString FormatPredicate(const TPredicate& predicate);
TString FormatIn(const TPredicate_TIn& in);
TString FormatCoalesce(const TExpression::TCoalesce& coalesce);
TString FormatIfExpression(const TExpression::TIf& sqlIf);
TString FormatUnwrap(const TExpression::TUnwrap& unwrap);
TString FormatStructMember(const TExpression::TStructMember& structMember);
TString FormatTupleNth(const TExpression::TTupleNth& tupleNth);
TString FormatListLookup(const TExpression::TListLookup& listIndex);
TString FormatDictLookup(const TExpression::TDictLookup& dictIndex);
TString FormatJsonExists(const TExpression::TJsonExists& jsonExists);
TString FormatJsonQuery(const TExpression::TJsonQuery& jsonQuery);
TString FormatJsonValue(const TExpression::TJsonValue& jsonValue);
TString FormatMinOf(const TExpression::TMinOf& minOf);
TString FormatMaxOf(const TExpression::TMaxOf& maxOf);
TString FormatCurrentUtcTimestamp(const TExpression::TCurrentUtcTimestamp& currentUtcTimestamp);

namespace {
TString ToIso8601(TDuration duration) {
    if (duration == TDuration::Zero()) {
        return "PT0S";
    }
    TStringBuilder result;
    result << "PT" << duration.Seconds();
    auto fraction = duration.MicroSecondsOfSecond();
    if (fraction != 0) {
        result << ".";
        result << Sprintf("%06d", fraction);
    }
    result << "S";
    return result;
}

struct TSerializationContext {
    const TCoArgument& Arg;
    TStringBuilder& Err;
    std::unordered_map<const TExprNode*, TExpression> LambdaArgs = {};
    TExprContext& Ctx;
};

bool SerializeExpression(const TExprBase& expression, TExpression* proto, TSerializationContext& ctx, ui64 depth);

bool SerializeMember(const TCoMember& member, TExpression* proto, TSerializationContext& ctx, ui64 depth) {
    if (member.Struct().Raw() == ctx.Arg.Raw()) {   // member callable called for lambda argument
        proto->set_column(member.Name().StringValue());
        return true;
    }
    auto structMember = proto->mutable_struct_member();
    structMember->set_field(member.Name().StringValue());
    return SerializeExpression(member.Struct(), structMember->mutable_operand(), ctx, depth + 1);
}

bool SerializeNth(const TCoNth& nth, TExpression* proto, TSerializationContext& ctx, ui64 depth) {
    auto tupleNth = proto->mutable_tuple_nth();
    auto index = TryFromString<ui64>(nth.Index().StringValue());
    if (!index) {
        ctx.Err << "Nth: expected ui64, got " << nth.Index().StringValue();
        return false;
    }
    tupleNth->set_field(*index);
    return SerializeExpression(nth.Tuple(), tupleNth->mutable_operand(), ctx, depth + 1);
}

bool SerializeLookup(const TCoLookup& lookup, TExpression* proto, TSerializationContext& ctx, ui64 depth) {
    auto collection = lookup.Collection().Ptr();
    if (collection->IsCallable("ToIndexDict") && collection->ChildrenSize() == 1) {
        auto listLookup = proto->mutable_list_lookup();
        return SerializeExpression(TExprBase(collection->ChildPtr(0)), listLookup->mutable_collection(), ctx, depth + 1) &&
               SerializeExpression(lookup.Lookup(), listLookup->mutable_index(), ctx, depth + 1);
    }
    auto dictLookup = proto->mutable_dict_lookup();
    return SerializeExpression(lookup.Collection(), dictLookup->mutable_collection(), ctx, depth + 1) &&
           SerializeExpression(lookup.Lookup(), dictLookup->mutable_index(), ctx, depth + 1);
}

bool SerializeJsonExists(const TCoJsonExists& jsonExists, TExpression* proto, TSerializationContext& ctx, ui64 depth) {
    if (!NPushdown::ExtractJsonExistsPassthrough(jsonExists, ctx.Err)) {
        return false;
    }
    auto jsonExistsProto = proto->mutable_json_exists();
    return SerializeExpression(jsonExists.Json(), jsonExistsProto->mutable_json(), ctx, depth + 1) &&
           SerializeExpression(jsonExists.JsonPath(), jsonExistsProto->mutable_json_path(), ctx, depth + 1);
}

bool SerializeJsonQuery(const TCoJsonQuery& jsonQuery, TExpression* proto, TSerializationContext& ctx, ui64 depth) {
    if (!NPushdown::ExtractJsonQueryPassthrough(jsonQuery, ctx.Err)) {
        return false;
    }
    auto jsonQueryProto = proto->mutable_json_query();
    return SerializeExpression(jsonQuery.Json(), jsonQueryProto->mutable_json(), ctx, depth + 1) &&
           SerializeExpression(jsonQuery.JsonPath(), jsonQueryProto->mutable_json_path(), ctx, depth + 1);
}

bool SerializeJsonValue(const TCoJsonValue& jsonValue, TExpression* proto, TSerializationContext& ctx, ui64 depth) {
    if (!NPushdown::ExtractJsonValuePassthrough(jsonValue, ctx.Err)) {
        return false;
    }
    auto jsonValueProto = proto->mutable_json_value();
    if (jsonValue.ReturningType()) {
        auto returningType = jsonValueProto->mutable_returning_type();

        if (auto maybeDataType = jsonValue.ReturningType().Maybe<TCoDataType>()) {
            const auto& dataType = maybeDataType.Cast();
            const auto& dataTypeStr = dataType.Type().StringValue();

#define MATCH_TYPE(TYPE, PROTO)                                        \
    if (dataTypeStr == #TYPE) {                                        \
        returningType->set_type_id(Ydb::Type_PrimitiveTypeId_##PROTO); \
    } else
#define MATCH_TYPE_INT(SIZE) MATCH_TYPE(Int##SIZE, INT##SIZE) MATCH_TYPE(Uint##SIZE, UINT##SIZE)
#define MATCH_TYPE_OPT(TYPE, PROTO, OPT) MATCH_TYPE(TYPE, PROTO) MATCH_TYPE(TYPE##OPT, PROTO##OPT)
            MATCH_TYPE(Bool, BOOL)
            MATCH_TYPE_INT(8)
            MATCH_TYPE_INT(16)
            MATCH_TYPE_INT(32)
            MATCH_TYPE_INT(64)
            MATCH_TYPE(Float, FLOAT)
            MATCH_TYPE(Double, DOUBLE)
            MATCH_TYPE_OPT(Date, DATE, 32)
            MATCH_TYPE_OPT(Datetime, DATETIME, 64)
            MATCH_TYPE_OPT(Timestamp, TIMESTAMP, 64)
            MATCH_TYPE(String, STRING)
            MATCH_TYPE(Utf8, UTF8)
            {
                ctx.Err << "JSON_VALUE: Unsupported RETURNING DataType: " << dataTypeStr;
                return false;
            }
#undef MATCH_TYPE_OPT
#undef MATCH_TYPE_INT
#undef MATCH_TYPE
        } else {
            ctx.Err << "JSON_VALUE: Unsupported RETURNING: " << jsonValue.ReturningType().Raw()->Dump();
            return false;
        }
    }
    return SerializeExpression(jsonValue.Json(), jsonValueProto->mutable_json(), ctx, depth + 1) &&
           SerializeExpression(jsonValue.JsonPath(), jsonValueProto->mutable_json_path(), ctx, depth + 1);
}

bool SerializeLambdaArgument(const TExprBase& node, TExpression* proto, TSerializationContext& ctx) {
    const auto it = ctx.LambdaArgs.find(node.Raw());
    if (it == ctx.LambdaArgs.end()) {   // node is not lambda argument
        return false;
    }
    *proto = it->second;
    return true;
}

template <class T>
T Cast(const TStringBuf& from) {
    return FromString<T>(from);
}

// Special conversion from TStringBuf to TString
template <>
TString Cast<TString>(const TStringBuf& from) {
    return TString(from);
}

bool SerializeCompare(const TCoCompare& compare, TPredicate* predicateProto, TSerializationContext& ctx, ui64 depth);
bool SerializeApply(const TCoApply& apply, TPredicate* proto, TSerializationContext& ctx, ui64 depth);
bool SerializeExists(const TCoExists& exists, TPredicate* proto, TSerializationContext& ctx, bool withNot, ui64 depth);
bool SerializeSqlIn(const TCoSqlIn& sqlIn, TPredicate* proto, TSerializationContext& ctx, ui64 depth);
bool SerializeIsNotDistinctFrom(const TExprBase& predicate, TPredicate* predicateProto, TSerializationContext& ctx, bool invert, ui64 depth);

#define MATCH_TYPE(DataType, PROTO_TYPE)             \
    if (dataSlot == NUdf::EDataSlot::DataType) {     \
        dstType->set_type_id(Ydb::Type::PROTO_TYPE); \
        return true;                                 \
    }

bool SerializeCastExpression(const TCoSafeCast& safeCast, TExpression* proto, TSerializationContext& ctx, ui64 depth) {
    const auto typeAnnotation = safeCast.Type().Ref().GetTypeAnn();
    if (!typeAnnotation) {
        ctx.Err << "expected non empty type annotation for safe cast";
        return false;
    }
    if (typeAnnotation->GetKind() != ETypeAnnotationKind::Type) {
        ctx.Err << "expected only type expression for safe cast";
        return false;
    }

    auto* dstProto = proto->mutable_cast();
    if (!SerializeExpression(safeCast.Value(), dstProto->mutable_value(), ctx, depth + 1)) {
        return false;
    }

    auto type = typeAnnotation->Cast<TTypeExprType>()->GetType();
    auto* dstType = dstProto->mutable_type();
    if (type->GetKind() == ETypeAnnotationKind::Optional) {
        type = type->Cast<TOptionalExprType>()->GetItemType();
        dstType = dstType->mutable_optional_type()->mutable_item();
    }
    if (type->GetKind() != ETypeAnnotationKind::Data) {
        ctx.Err << "expected only data type or optional data type for safe cast";
        return false;
    }
    const auto dataSlot = type->Cast<TDataExprType>()->GetSlot();

    MATCH_TYPE(Bool, BOOL);
    MATCH_TYPE(Int8, INT8);
    MATCH_TYPE(Int16, INT16);
    MATCH_TYPE(Int32, INT32);
    MATCH_TYPE(Int64, INT64);
    MATCH_TYPE(Uint8, UINT8);
    MATCH_TYPE(Uint16, UINT16);
    MATCH_TYPE(Uint32, UINT32);
    MATCH_TYPE(Uint64, UINT64);
    MATCH_TYPE(Float, FLOAT);
    MATCH_TYPE(Double, DOUBLE);
    MATCH_TYPE(String, STRING);
    MATCH_TYPE(Utf8, UTF8);
    MATCH_TYPE(Json, JSON);
    MATCH_TYPE(Timestamp, TIMESTAMP);
    MATCH_TYPE(Interval, INTERVAL);
    MATCH_TYPE(Date, DATE);
    // see also SerializeExpression/MATCH_ATOM

    ctx.Err << "unknown data slot " << NUdf::GetDataTypeInfo(dataSlot).Name << " for safe cast";
    return false;
}

#undef MATCH_TYPE

bool SerializeToBytesExpression(const TExprBase& toBytes, TExpression* proto, TSerializationContext& ctx, ui64 depth) {
    if (toBytes.Ref().ChildrenSize() != 1) {
        ctx.Err << "invalid ToBytes expression, expected 1 child but got " << toBytes.Ref().ChildrenSize();
        return false;
    }

    const auto toBytesExpr = TExprBase(toBytes.Ref().ChildPtr(0));
    auto typeAnnotation = toBytesExpr.Ref().GetTypeAnn();
    if (!typeAnnotation) {
        ctx.Err << "expected non empty type annotation for ToBytes";
        return false;
    }
    if (typeAnnotation->GetKind() == ETypeAnnotationKind::Optional) {
        typeAnnotation = typeAnnotation->Cast<TOptionalExprType>()->GetItemType();
    }
    if (typeAnnotation->GetKind() != ETypeAnnotationKind::Data) {
        ctx.Err << "expected data type or optional from data type in ToBytes";
        return false;
    }

    const auto dataSlot = typeAnnotation->Cast<TDataExprType>()->GetSlot();
    if (!IsDataTypeString(dataSlot) && dataSlot != NUdf::EDataSlot::JsonDocument) {
        ctx.Err << "expected only string like input type for ToBytes";
        return false;
    }

    auto* dstProto = proto->mutable_cast();
    dstProto->mutable_type()->set_type_id(Ydb::Type::STRING);
    return SerializeExpression(toBytesExpr, dstProto->mutable_value(), ctx, depth + 1);
}

bool SerializeToStringExpression(const TExprBase& toString, TExpression* proto, TSerializationContext& ctx, ui64 depth) {
    if (toString.Ref().ChildrenSize() != 1) {
        ctx.Err << "invalid ToString expression, expected 1 child but got " << toString.Ref().ChildrenSize();
        return false;
    }

    const auto toStringExpr = TExprBase(toString.Ref().ChildPtr(0));
    auto typeAnnotation = toStringExpr.Ref().GetTypeAnn();
    if (!typeAnnotation) {
        ctx.Err << "expected non empty type annotation for ToString";
        return false;
    }

    if (typeAnnotation->GetKind() == ETypeAnnotationKind::Optional) {
        typeAnnotation = typeAnnotation->Cast<TOptionalExprType>()->GetItemType();
    }

    if (typeAnnotation->GetKind() != ETypeAnnotationKind::Data) {
        ctx.Err << "expected data type or optional from data type in ToString";
        return false;
    }

    const auto dataSlot = typeAnnotation->Cast<TDataExprType>()->GetSlot();
    if (!IsDataTypeString(dataSlot) && dataSlot != NUdf::EDataSlot::JsonDocument) {
        ctx.Err << "expected only string like input type for ToString";
        return false;
    }

    auto* dstProto = proto->mutable_cast();
    dstProto->mutable_type()->set_type_id(Ydb::Type::STRING);
    return SerializeExpression(toStringExpr, dstProto->mutable_value(), ctx, depth + 1);
}

bool SerializeFlatMap(const TCoFlatMap& flatMap, TExpression* proto, TSerializationContext& ctx, ui64 depth) {
    const auto lambda = flatMap.Lambda();
    const auto lambdaArgs = lambda.Args();
    if (lambdaArgs.Size() != 1) {
        ctx.Err << "expected only one argument for flat map lambda";
        return false;
    }

    auto* dstProto = proto->mutable_if_();
    dstProto->mutable_else_expression()->mutable_null();
    auto* dstInput = dstProto->mutable_predicate()->mutable_is_not_null()->mutable_value();
    if (!SerializeExpression(flatMap.Input(), dstInput, ctx, depth + 1)) {
        return false;
    }

    // Duplicated arguments is ok, maybe one lambda was used twice
    ctx.LambdaArgs.insert({ lambdaArgs.Ref().Child(0), *dstInput });
    return SerializeExpression(lambda.Body(), dstProto->mutable_then_expression(), ctx, depth + 1);
}

bool SerializeUuid(const TCoUuid& uuid, TExpression* proto, TSerializationContext& ctx, ui64 /*depth*/) {
    const auto literal = uuid.Literal().StringValue();
    if (literal.size() != 16) {
        ctx.Err << "Uuid: expected 16-byte literal, got size " << literal.size();
        return false;
    }
    auto* value = proto->mutable_typed_value();
    value->mutable_type()->set_type_id(Ydb::Type::UUID);
    const ui64 low = LittleToHost(ReadUnaligned<ui64>(literal.data()));
    const ui64 high = LittleToHost(ReadUnaligned<ui64>(literal.data() + sizeof(ui64)));
    auto* v = value->mutable_value();
    v->set_low_128(low);
    v->set_high_128(high);
    return true;
}

bool SerializeDecimal(const TCoDecimal& coDecimal, TExpression* proto, TSerializationContext& /*ctx*/, ui64 /*depth*/) {
    auto* protoTypedValue = proto->mutable_typed_value();
    auto* protoDecimalType = protoTypedValue->mutable_type()->mutable_decimal_type();

    // extract precision and scale
    auto precision = FromString<ui32>(coDecimal.Precision().StringValue());
    auto scale = FromString<ui32>(coDecimal.Scale().StringValue());
    protoDecimalType->set_precision(precision);
    protoDecimalType->set_scale(scale);

    // extract decimal value itself
    auto decimal = NDecimal::FromString(coDecimal.Cast<TCoDecimal>().Literal().Value(), precision, scale);
    static_assert(sizeof(decimal) == 16, "wrong TInt128 size");

    // Set the bytes value with the 16 buffer containing the decimal value bytes
    protoTypedValue->mutable_value()->set_bytes_value(reinterpret_cast<char*>(&decimal), sizeof(decimal));

    return true;
}

#define MATCH_ATOM(AtomType, ATOM_ENUM, proto_name, cpp_type)                             \
    if (auto atom = expression.Maybe<Y_CAT(TCo, AtomType)>()) {                           \
        auto* value = proto->mutable_typed_value();                                       \
        auto* t = value->mutable_type();                                                  \
        t->set_type_id(Ydb::Type::ATOM_ENUM);                                             \
        auto* v = value->mutable_value();                                                 \
        v->Y_CAT(Y_CAT(set_, proto_name), _value)(Cast<cpp_type>(atom.Cast().Literal())); \
        return true;                                                                      \
    }

#define MATCH_ARITHMETICAL(OpType, OP_ENUM)                                                         \
    if (auto maybeExpr = expression.Maybe<Y_CAT(TCo, OpType)>()) {                                  \
        auto expr = maybeExpr.Cast();                                                               \
        auto* exprProto = proto->mutable_arithmetical_expression();                                 \
        exprProto->set_operation(TExpression::TArithmeticalExpression::OP_ENUM);                    \
        return SerializeExpression(expr.Left(), exprProto->mutable_left_value(), ctx, depth + 1) && \
               SerializeExpression(expr.Right(), exprProto->mutable_right_value(), ctx, depth + 1); \
    }

#define MATCH_UNARY_OP(OpType, op_name)                                                             \
    if (auto maybeExpr = expression.Maybe<Y_CAT(TCo, OpType)>()) {                                  \
        auto expr = maybeExpr.Cast();                                                               \
        auto* exprProto = proto->Y_CAT(mutable_, op_name)();                                        \
        const auto child = expression.Ptr()->ChildPtr(0);                                           \
        if (!SerializeExpression(TExprBase(child), exprProto->mutable_operand(), ctx, depth + 1)) { \
            return false;                                                                           \
        }                                                                                           \
        return true;                                                                                \
    }

#define MATCH_VAR_ARG_OP(OpType, op_name)                                                            \
    if (auto maybeExpr = expression.Maybe<Y_CAT(TCo, OpType)>()) {                                   \
        auto expr = maybeExpr.Cast();                                                                \
        auto* exprProto = proto->Y_CAT(mutable_, op_name)();                                         \
        for (const auto& child : expr.Ref().Children()) {                                            \
            if (!SerializeExpression(TExprBase(child), exprProto->add_operands(), ctx, depth + 1)) { \
                return false;                                                                        \
            }                                                                                        \
        }                                                                                            \
        return true;                                                                                 \
    }

bool SerializeSqlIfExpression(const TCoIf& sqlIf, TExpression* proto, TSerializationContext& ctx, ui64 depth);

bool SerializeCoalesceExpression(const TCoCoalesce& coalesce, TExpression* proto, TSerializationContext& ctx, ui64 depth);

bool SerializeExpression(const TExprBase& expression, TExpression* proto, TSerializationContext& ctx, ui64 depth) {
    if (auto member = expression.Maybe<TCoMember>()) {
        return SerializeMember(member.Cast(), proto, ctx, depth);
    }
    if (auto nth = expression.Maybe<TCoNth>()) {
        return SerializeNth(nth.Cast(), proto, ctx, depth);
    }
    if (auto lookup = expression.Maybe<TCoLookup>()) {
        return SerializeLookup(lookup.Cast(), proto, ctx, depth);
    }
    if (auto list = NPushdown::ExtractListHeadInput(expression)) {
        auto* lookup = proto->mutable_list_lookup();
        auto* index = lookup->mutable_index()->mutable_typed_value();
        index->mutable_type()->set_type_id(Ydb::Type::UINT64);
        index->mutable_value()->set_uint64_value(0);
        return SerializeExpression(list.Cast(), lookup->mutable_collection(), ctx, depth + 1);
    }
    if (auto jsonExists = expression.Maybe<TCoJsonExists>()) {
        return SerializeJsonExists(jsonExists.Cast(), proto, ctx, depth);
    }
    if (auto jsonQuery = expression.Maybe<TCoJsonQuery>()) {
        return SerializeJsonQuery(jsonQuery.Cast(), proto, ctx, depth);
    }
    if (auto jsonValue = expression.Maybe<TCoJsonValue>()) {
        return SerializeJsonValue(jsonValue.Cast(), proto, ctx, depth);
    }
    if (auto coalesce = expression.Maybe<TCoCoalesce>()) {
        return SerializeCoalesceExpression(coalesce.Cast(), proto, ctx, depth);
    }
    if (auto sqlIf = expression.Maybe<TCoIf>()) {
        return SerializeSqlIfExpression(sqlIf.Cast(), proto, ctx, depth);
    }
    if (auto just = expression.Maybe<TCoJust>()) {
        return SerializeExpression(TExprBase(just.Cast().Input()), proto, ctx, depth + 1);
    }
    if (auto safeCast = expression.Maybe<TCoSafeCast>()) {
        return SerializeCastExpression(safeCast.Cast(), proto, ctx, depth);
    }
    if (expression.Ref().IsCallable("ToBytes")) {
        return SerializeToBytesExpression(expression, proto, ctx, depth);
    }
    if (expression.Ref().IsCallable("ToString")) {
        return SerializeToStringExpression(expression, proto, ctx, depth);
    }
    if (auto flatMap = expression.Maybe<TCoFlatMap>()) {
        return SerializeFlatMap(flatMap.Cast(), proto, ctx, depth);
    }
    if (auto dependsOn = expression.Maybe<TCoDependsOn>()) {
        return SerializeExpression(dependsOn.Cast().Input(), proto, ctx, depth + 1);
    }
    if (auto decimal = expression.Maybe<TCoDecimal>()) {
        return SerializeDecimal(decimal.Cast(), proto, ctx, depth);
    }
    if (auto uuid = expression.Maybe<TCoUuid>()) {
        return SerializeUuid(uuid.Cast(), proto, ctx, depth);
    }
    if (auto compare = expression.Maybe<TCoCompare>()) {
        return SerializeCompare(compare.Cast(), proto->mutable_predicate(), ctx, depth);
    }
    if (auto apply = expression.Maybe<TCoApply>()) {
        return SerializeApply(apply.Cast(), proto->mutable_predicate(), ctx, depth);
    }
    if (auto exists = expression.Maybe<TCoExists>()) {
        return SerializeExists(exists.Cast(), proto->mutable_predicate(), ctx, false, depth);
    }
    if (auto in = expression.Maybe<TCoSqlIn>()) {
        return SerializeSqlIn(in.Cast(), proto->mutable_predicate(), ctx, depth);
    }
    if (expression.Ref().IsCallable("IsNotDistinctFrom")) {
        return SerializeIsNotDistinctFrom(expression, proto->mutable_predicate(), ctx, false, depth);
    }
    if (expression.Ref().IsCallable("IsDistinctFrom")) {
        return SerializeIsNotDistinctFrom(expression, proto->mutable_predicate(), ctx, true, depth);
    }

    // data
    MATCH_ATOM(Bool, BOOL, bool, bool);
    MATCH_ATOM(Int8, INT8, int32, i8);
    MATCH_ATOM(Uint8, UINT8, uint32, ui8);
    MATCH_ATOM(Int16, INT16, int32, i16);
    MATCH_ATOM(Uint16, UINT16, uint32, ui16);
    MATCH_ATOM(Int32, INT32, int32, i32);
    MATCH_ATOM(Uint32, UINT32, uint32, ui32);
    MATCH_ATOM(Int64, INT64, int64, i64);
    MATCH_ATOM(Uint64, UINT64, uint64, ui64);
    MATCH_ATOM(Float, FLOAT, float, float);
    MATCH_ATOM(Double, DOUBLE, double, double);
    MATCH_ATOM(String, STRING, bytes, TString);
    MATCH_ATOM(Utf8, UTF8, text, TString);
    MATCH_ATOM(Timestamp, TIMESTAMP, int64, i64);
    MATCH_ATOM(Interval, INTERVAL, int64, i64);
    // Arrow vector holds value with ui16 type
    // Proto value does not have ability to store
    // ui16 type that's why uint32 is used
    MATCH_ATOM(Date, DATE, uint32, ui16);
    // see also SerializeCastExpression/MATCH_TYPE
    MATCH_ARITHMETICAL(Sub, SUB);
    MATCH_ARITHMETICAL(Add, ADD);
    MATCH_ARITHMETICAL(Mul, MUL);
    MATCH_ARITHMETICAL(Div, DIV);
    MATCH_ARITHMETICAL(Mod, MOD);
    MATCH_UNARY_OP(Unwrap, unwrap);
    MATCH_VAR_ARG_OP(Min, min_of);
    MATCH_VAR_ARG_OP(Max, max_of);
    MATCH_VAR_ARG_OP(CurrentUtcTimestamp, current_utc_timestamp);

    if (auto maybeNull = expression.Maybe<TCoNull>()) {
        proto->mutable_null();
        return true;
    }

    // Try to serialize as lambda argument
    if (SerializeLambdaArgument(expression, proto, ctx)) {
        return true;
    }

    ctx.Err << "unknown expression: " << expression.Raw()->Content();
    return false;
}

#undef MATCH_ATOM
#undef MATCH_ARITHMETICAL
#undef MATCH_UNARY_OP
#undef MATCH_VAR_ARG_OP

#define EXPR_NODE_TO_COMPARE_TYPE(TExprNodeType, COMPARE_TYPE)       \
    if (!opMatched && compare.Maybe<TExprNodeType>()) {              \
        opMatched = true;                                            \
        proto->set_operation(TPredicate::TComparison::COMPARE_TYPE); \
    }

bool SerializeCompare(const TCoCompare& compare, TPredicate* predicateProto, TSerializationContext& ctx, ui64 depth) {
    TPredicate::TComparison* proto = predicateProto->mutable_comparison();
    bool opMatched = false;

    EXPR_NODE_TO_COMPARE_TYPE(TCoCmpEqual, EQ);
    EXPR_NODE_TO_COMPARE_TYPE(TCoCmpNotEqual, NE);
    EXPR_NODE_TO_COMPARE_TYPE(TCoCmpLess, L);
    EXPR_NODE_TO_COMPARE_TYPE(TCoCmpLessOrEqual, LE);
    EXPR_NODE_TO_COMPARE_TYPE(TCoCmpGreater, G);
    EXPR_NODE_TO_COMPARE_TYPE(TCoCmpGreaterOrEqual, GE);
    EXPR_NODE_TO_COMPARE_TYPE(TCoAggrEqual, IND);
    EXPR_NODE_TO_COMPARE_TYPE(TCoAggrNotEqual, ID);
    EXPR_NODE_TO_COMPARE_TYPE(TCoCmpStartsWith, STARTS_WITH);
    EXPR_NODE_TO_COMPARE_TYPE(TCoCmpEndsWith, ENDS_WITH);
    EXPR_NODE_TO_COMPARE_TYPE(TCoCmpStringContains, CONTAINS);

    if (proto->operation() == TPredicate::TComparison::COMPARISON_OPERATION_UNSPECIFIED) {
        ctx.Err << "unknown compare operation: " << compare.Raw()->Content();
        return false;
    }
    return SerializeExpression(compare.Left(), proto->mutable_left_value(), ctx, depth + 1) &&
           SerializeExpression(compare.Right(), proto->mutable_right_value(), ctx, depth + 1);
}

#undef EXPR_NODE_TO_COMPARE_TYPE

bool SerializePredicate(const TExprBase& predicate, TPredicate* proto, TSerializationContext& ctx, ui64 depth);

bool SerializeSqlIfExpression(const TCoIf& sqlIf, TExpression* proto, TSerializationContext& ctx, ui64 depth) {
    auto* dstProto = proto->mutable_if_();
    return SerializePredicate(TExprBase(sqlIf.Predicate()), dstProto->mutable_predicate(), ctx, depth + 1) &&
           SerializeExpression(TExprBase(sqlIf.ThenValue()), dstProto->mutable_then_expression(), ctx, depth + 1) &&
           SerializeExpression(TExprBase(sqlIf.ElseValue()), dstProto->mutable_else_expression(), ctx, depth + 1);
}

bool SerializeSqlIfPredicate(const TCoIf& sqlIf, TPredicate* proto, TSerializationContext& ctx, ui64 depth) {
    auto* dstProto = proto->mutable_if_();
    return SerializePredicate(TExprBase(sqlIf.Predicate()), dstProto->mutable_predicate(), ctx, depth + 1) &&
           SerializePredicate(TExprBase(sqlIf.ThenValue()), dstProto->mutable_then_predicate(), ctx, depth + 1) &&
           SerializePredicate(TExprBase(sqlIf.ElseValue()), dstProto->mutable_else_predicate(), ctx, depth + 1);
}

template <typename TProto>
void UnwrapNestedCoalesce(TProto* proto) {
    // We can unwrap nested COALESCE:
    // COALESCE(..., COALESCE(Predicate_1, Predicate_2), ...) -> COALESCE(..., Predicate_1, Predicate_2, ...)
    if (proto->operands().rbegin()->has_coalesce()) {
        auto coalesceOperands = std::move(*proto->mutable_operands()->rbegin()->mutable_coalesce()->mutable_operands());
        proto->mutable_operands()->RemoveLast();
        proto->mutable_operands()->Add(coalesceOperands.begin(), coalesceOperands.end());
    }
}

bool SerializeCoalesceExpression(const TCoCoalesce& coalesce, TExpression* proto, TSerializationContext& ctx, ui64 depth) {
    auto* dstProto = proto->mutable_coalesce();
    for (const auto& child : coalesce.Ptr()->Children()) {
        if (!SerializeExpression(TExprBase(child), dstProto->add_operands(), ctx, depth + 1)) {
            return false;
        }
        UnwrapNestedCoalesce(dstProto);
    }
    return true;
}

bool SerializeCoalescePredicate(const TCoCoalesce& coalesce, TPredicate* proto, TSerializationContext& ctx, ui64 depth) {
    // Special case for top level COALESCE: COALESCE(Predicate, FALSE)
    // We can assume NULL as FALSE and skip COALESCE
    if (depth == 0) {
        auto value = coalesce.Value().Maybe<TCoBool>();
        if (value && TStringBuf(value.Cast().Literal()) == "false"sv) {
            return SerializePredicate(TExprBase(coalesce.Predicate()), proto, ctx, 0);
        }
    }

    auto* dstProto = proto->mutable_coalesce();
    for (const auto& child : coalesce.Ptr()->Children()) {
        if (!SerializePredicate(TExprBase(child), dstProto->add_operands(), ctx, depth + 1)) {
            return false;
        }
        UnwrapNestedCoalesce(dstProto);
    }
    return true;
}

bool SerializeExists(const TCoExists& exists, TPredicate* proto, TSerializationContext& ctx, bool withNot, ui64 depth) {
    auto* expressionProto = withNot ? proto->mutable_is_null()->mutable_value() : proto->mutable_is_not_null()->mutable_value();
    return SerializeExpression(exists.Optional(), expressionProto, ctx, depth + 1);
}

bool SerializeSqlIn(const TCoSqlIn& sqlIn, TPredicate* proto, TSerializationContext& ctx, ui64 depth) {
    auto* dstProto = proto->mutable_in();
    const TExprBase& expr = sqlIn.Collection();
    const TExprBase& lookup = sqlIn.Lookup();

    auto* expressionProto = dstProto->mutable_value();
    SerializeExpression(lookup, expressionProto, ctx, depth + 1);

    TExprNode::TPtr collection;
    if (expr.Ref().IsList()) {
        collection = expr.Ptr();
    } else if (auto maybeAsList = expr.Maybe<TCoAsList>()) {
        collection = maybeAsList.Cast().Ptr();
    } else {
        ctx.Err << "unknown source for in: " << expr.Ref().Content();
        return false;
    }

    for (auto& child : collection->Children()) {
        if (!SerializeExpression(TExprBase(child), dstProto->add_set(), ctx, depth + 1)) {
            return false;
        }
    }
    return true;
}

bool SerializeIsNotDistinctFrom(const TExprBase& predicate, TPredicate* predicateProto, TSerializationContext& ctx, bool invert, ui64 depth) {
    if (predicate.Ref().ChildrenSize() != 2) {
        ctx.Err << "invalid IsNotDistinctFrom predicate, expected 2 children but got " << predicate.Ref().ChildrenSize();
        return false;
    }
    TPredicate::TComparison* proto = predicateProto->mutable_comparison();
    proto->set_operation(!invert ? TPredicate::TComparison::IND : TPredicate::TComparison::ID);
    return SerializeExpression(TExprBase(predicate.Ref().ChildPtr(0)), proto->mutable_left_value(), ctx, depth + 1) &&
           SerializeExpression(TExprBase(predicate.Ref().ChildPtr(1)), proto->mutable_right_value(), ctx, depth + 1);
}

bool SerializeAnd(const TCoAnd& andExpr, TPredicate* proto, TSerializationContext& ctx, ui64 depth) {
    auto* dstProto = proto->mutable_conjunction();
    for (const auto& child : andExpr.Ptr()->Children()) {
        if (!SerializePredicate(TExprBase(child), dstProto->add_operands(), ctx, depth + 1)) {
            return false;
        }
    }
    return true;
}

bool SerializeOr(const TCoOr& orExpr, TPredicate* proto, TSerializationContext& ctx, ui64 depth) {
    auto* dstProto = proto->mutable_disjunction();
    for (const auto& child : orExpr.Ptr()->Children()) {
        if (!SerializePredicate(TExprBase(child), dstProto->add_operands(), ctx, depth + 1)) {
            return false;
        }
    }
    return true;
}

bool SerializeNot(const TCoNot& notExpr, TPredicate* proto, TSerializationContext& ctx, ui64 depth) {
    // Special case: (Not (Exists ...))
    if (auto exists = notExpr.Value().Maybe<TCoExists>()) {
        return SerializeExists(exists.Cast(), proto, ctx, true, depth + 1);
    }
    auto* dstProto = proto->mutable_negation();
    return SerializePredicate(notExpr.Value(), dstProto->mutable_operand(), ctx, depth + 1);
}

bool SerializeMember(const TCoMember& member, TPredicate* proto, TSerializationContext& ctx, ui64 depth) {
    return SerializeMember(member, proto->mutable_bool_expression()->mutable_value(), ctx, depth);
}

bool SerializeNth(const TCoNth& nth, TPredicate* proto, TSerializationContext& ctx, ui64 depth) {
    return SerializeNth(nth, proto->mutable_bool_expression()->mutable_value(), ctx, depth);
}

bool SerializeLookup(const TCoLookup& Lookup, TPredicate* proto, TSerializationContext& ctx, ui64 depth) {
    return SerializeLookup(Lookup, proto->mutable_bool_expression()->mutable_value(), ctx, depth);
}

bool SerializeJsonExists(const TCoJsonExists& jsonExists, TPredicate* proto, TSerializationContext& ctx, ui64 depth) {
    return SerializeJsonExists(jsonExists, proto->mutable_bool_expression()->mutable_value(), ctx, depth);
}

bool SerializeJsonQuery(const TCoJsonQuery& jsonQuery, TPredicate* proto, TSerializationContext& ctx, ui64 depth) {
    return SerializeJsonQuery(jsonQuery, proto->mutable_bool_expression()->mutable_value(), ctx, depth);
}

bool SerializeJsonValue(const TCoJsonValue& jsonValue, TPredicate* proto, TSerializationContext& ctx, ui64 depth) {
    return SerializeJsonValue(jsonValue, proto->mutable_bool_expression()->mutable_value(), ctx, depth);
}

bool SerializeRegexp(const TCoUdf& regexp, const TExprNode::TListType& children, TPredicate* proto, TSerializationContext& ctx, ui64 depth) {
    if (children.size() != 2) {
        ctx.Err << "expected exactly one argument for UDF function Re2.Grep, but got: " << children.size() - 1;
        return false;
    }

    const auto& maybeRunConfig = regexp.RunConfigValue();
    if (!maybeRunConfig) {
        ctx.Err << "predicate for REGEXP can't be empty";
        return false;
    }
    const auto& runConfig = maybeRunConfig.Cast().Ref();

    if (runConfig.ChildrenSize() != 2) {
        ctx.Err << "expected exactly two run config options for UDF Re2.Grep, but got: " << runConfig.ChildrenSize();
        return false;
    }

    auto* dstProto = proto->mutable_regexp();
    return SerializeExpression(TExprBase(runConfig.ChildPtr(0)), dstProto->mutable_pattern(), ctx, depth + 1) &&
           SerializeExpression(TExprBase(children[1]), dstProto->mutable_value(), ctx, depth + 1);
}

bool SerializeLikeExpression(const NPushdown::TLikeSettings& settings, TPredicate* proto, TSerializationContext& ctx, ui64 depth) {
    auto* dstProto = proto->mutable_like();
    if (settings.Escape && !SerializeExpression(TExprBase(settings.Escape), dstProto->mutable_escape(), ctx, depth + 1)) {
        return false;
    }
    dstProto->set_case_sensitive(settings.CaseSensitive);
    return SerializeExpression(TExprBase(settings.Pattern), dstProto->mutable_pattern(), ctx, depth + 1) &&
           SerializeExpression(TExprBase(settings.Haystack), dstProto->mutable_value(), ctx, depth + 1);
}

bool SerializeApply(const TCoApply& apply, TPredicate* proto, TSerializationContext& ctx, ui64 depth) {
    if (auto settings = NPushdown::ExtractLikeSettings(apply)) {
        return SerializeLikeExpression(*settings, proto, ctx, depth);
    }
    const auto& maybeUdf = apply.Callable().Maybe<TCoUdf>();
    if (!maybeUdf) {
        ctx.Err << "expected only UDF apply, but got: " << apply.Callable().Ref().Content();
        return false;
    }
    const auto& udf = maybeUdf.Cast();

    if (TStringBuf(udf.MethodName()) == "Re2.Grep"sv) {
        return SerializeRegexp(udf, apply.Ref().ChildrenList(), proto, ctx, depth);
    }

    ctx.Err << "unknown UDF in apply: " << TStringBuf(udf.MethodName());
    return false;
}

bool SerializePredicate(const TExprBase& predicate, TPredicate* proto, TSerializationContext& ctx, ui64 depth) {
    if (auto compare = predicate.Maybe<TCoCompare>()) {
        return SerializeCompare(compare.Cast(), proto, ctx, depth);
    }
    if (auto coalesce = predicate.Maybe<TCoCoalesce>()) {
        return SerializeCoalescePredicate(coalesce.Cast(), proto, ctx, depth);
    }
    if (auto andExpr = predicate.Maybe<TCoAnd>()) {
        return SerializeAnd(andExpr.Cast(), proto, ctx, depth);
    }
    if (auto orExpr = predicate.Maybe<TCoOr>()) {
        return SerializeOr(orExpr.Cast(), proto, ctx, depth);
    }
    if (auto notExpr = predicate.Maybe<TCoNot>()) {
        return SerializeNot(notExpr.Cast(), proto, ctx, depth);
    }
    if (auto member = predicate.Maybe<TCoMember>()) {
        return SerializeMember(member.Cast(), proto, ctx, depth);
    }
    if (auto nth = predicate.Maybe<TCoNth>()) {
        return SerializeNth(nth.Cast(), proto, ctx, depth);
    }
    if (auto lookup = predicate.Maybe<TCoLookup>()) {
        return SerializeLookup(lookup.Cast(), proto, ctx, depth);
    }
    if (auto jsonValue = predicate.Maybe<TCoJsonValue>()) {
        return SerializeJsonValue(jsonValue.Cast(), proto, ctx, depth);
    }
    if (auto jsonExists = predicate.Maybe<TCoJsonExists>()) {
        return SerializeJsonExists(jsonExists.Cast(), proto, ctx, depth);
    }
    if (auto jsonQuery = predicate.Maybe<TCoJsonQuery>()) {
        return SerializeJsonQuery(jsonQuery.Cast(), proto, ctx, depth);
    }
    if (auto exists = predicate.Maybe<TCoExists>()) {
        return SerializeExists(exists.Cast(), proto, ctx, false, depth);
    }
    if (auto sqlIn = predicate.Maybe<TCoSqlIn>()) {
        return SerializeSqlIn(sqlIn.Cast(), proto, ctx, depth);
    }
    if (predicate.Ref().IsCallable("IsNotDistinctFrom")) {
        return SerializeIsNotDistinctFrom(predicate, proto, ctx, false, depth);
    }
    if (predicate.Ref().IsCallable("IsDistinctFrom")) {
        return SerializeIsNotDistinctFrom(predicate, proto, ctx, true, depth);
    }
    if (auto sqlIf = predicate.Maybe<TCoIf>()) {
        return SerializeSqlIfPredicate(sqlIf.Cast(), proto, ctx, depth);
    }
    if (auto just = predicate.Maybe<TCoJust>()) {
        return SerializePredicate(TExprBase(just.Cast().Input()), proto, ctx, depth + 1);
    }
    if (auto apply = predicate.Maybe<TCoApply>()) {
        return SerializeApply(apply.Cast(), proto, ctx, depth);
    }

    // Try to serialize predicate as boolean expression
    // For example single bool value TRUE in COALESCE or IF
    return SerializeExpression(predicate, proto->mutable_bool_expression()->mutable_value(), ctx, depth);
}
}   // namespace

TString FormatStructMember(const TExpression::TStructMember& structMember) {
    return TStringBuilder() << '(' << FormatExpression(structMember.operand()) << ')' << "."
                            << NKikimr::QuoteYqlIdentifier(structMember.field());
}

TString FormatTupleNth(const TExpression::TTupleNth& tupleNth) {
    return TStringBuilder() << '(' << FormatExpression(tupleNth.operand()) << ')' << ".`" << tupleNth.field() << "`";
}

TString FormatListLookup(const TExpression::TListLookup& listLookup) {
    return TStringBuilder() << '(' << FormatExpression(listLookup.collection()) << ')' << "[" << FormatExpression(listLookup.index()) << "]";
}

TString FormatDictLookup(const TExpression::TDictLookup& dictLookup) {
    return TStringBuilder() << '(' << FormatExpression(dictLookup.collection()) << ')' << "[" << FormatExpression(dictLookup.index()) << "]";
}

TString FormatJsonExists(const TExpression::TJsonExists& jsonExists) {
    TStringBuilder res;
    res << "JSON_EXISTS(" << FormatExpression(jsonExists.json()) << ',' << FormatExpression(jsonExists.json_path());
    res << ")";
    return res;
}

TString FormatJsonQuery(const TExpression::TJsonQuery& jsonQuery) {
    TStringBuilder res;
    res << "JSON_QUERY(" << FormatExpression(jsonQuery.json()) << ',' << FormatExpression(jsonQuery.json_path()) << ")";
    return res;
}

TString FormatJsonValue(const TExpression::TJsonValue& jsonValue) {
    TStringBuilder res;
    res << "JSON_VALUE(" << FormatExpression(jsonValue.json()) << ',' << FormatExpression(jsonValue.json_path());
    if (jsonValue.has_returning_type()) {
        res << " RETURNING " << FormatType(jsonValue.returning_type());
    }
    res << ")";
    return res;
}

TString FormatValue(const Ydb::Value& value) {
    switch (value.value_case()) {
        case Ydb::Value::kBoolValue:
            return value.bool_value() ? "TRUE" : "FALSE";
        case Ydb::Value::kInt32Value:
            return ToString(value.int32_value());
        case Ydb::Value::kUint32Value:
            return ToString(value.uint32_value());
        case Ydb::Value::kInt64Value:
            return ToString(value.int64_value());
        case Ydb::Value::kUint64Value:
            return ToString(value.uint64_value());
        case Ydb::Value::kFloatValue:
            return ToString(value.float_value());
        case Ydb::Value::kDoubleValue:
            return ToString(value.double_value());
        case Ydb::Value::kBytesValue:
            return NFq::EncloseAndEscapeString(value.bytes_value(), '"');
        case Ydb::Value::kTextValue:
            return NFq::EncloseAndEscapeString(value.text_value(), '"');
        default:
            throw yexception() << "Failed to format ydb value, value case " << static_cast<ui64>(value.value_case()) << " is not supported";
    }
}

TString FormatPrimitiveType(const Ydb::Type::PrimitiveTypeId& typeId) {
    switch (typeId) {
        case Ydb::Type::UUID:
            return "Uuid";
        case Ydb::Type::BOOL:
            return "Bool";
        case Ydb::Type::INT8:
            return "Int8";
        case Ydb::Type::INT16:
            return "Int16";
        case Ydb::Type::INT32:
            return "Int32";
        case Ydb::Type::INT64:
            return "Int64";
        case Ydb::Type::UINT8:
            return "Uint8";
        case Ydb::Type::UINT16:
            return "Uint16";
        case Ydb::Type::UINT32:
            return "Uint32";
        case Ydb::Type::UINT64:
            return "Uint64";
        case Ydb::Type::FLOAT:
            return "Float";
        case Ydb::Type::DOUBLE:
            return "Double";
        case Ydb::Type::DATETIME:
            return "Datetime";
        case Ydb::Type::DATETIME64:
            return "Datetime64";
        case Ydb::Type::TIMESTAMP:
            return "Timestamp";
        case Ydb::Type::TIMESTAMP64:
            return "Timestamp64";
        case Ydb::Type::INTERVAL:
            return "Interval";
        case Ydb::Type::STRING:
            return "String";
        case Ydb::Type::UTF8:
            return "Utf8";
        case Ydb::Type::JSON:
            return "Json";
        case Ydb::Type::DATE:
            return "Date";
        case Ydb::Type::DATE32:
            return "Date32";
        default:
            throw yexception() << "Failed to format primitive type, type case " << static_cast<ui64>(typeId) << " is not supported";
    }
}

TString FormatType(const Ydb::Type& type) {
    switch (type.type_case()) {
        case Ydb::Type::kTypeId:
            return FormatPrimitiveType(type.type_id());
        case Ydb::Type::kOptionalType:
            return TStringBuilder() << FormatType(type.optional_type().item()) << "?";
        default:
            throw yexception() << "Failed to format ydb type, type id " << static_cast<ui64>(type.type_case()) << " is not supported";
    }
}

TString FormatTypedValue(const Ydb::TypedValue& typedValue) {
    const auto& type = typedValue.type();
    switch (type.type_case()) {
        case Ydb::Type::kTypeId: {
            const auto& typeId = type.type_id();
            switch (typeId) {
                case Ydb::Type::UUID: {
                    const auto& value = typedValue.value();
                    switch (value.value_case()) {
                        case Ydb::Value::kLow128: {
                            TStringStream uuid;
                            NKikimr::NUuid::UuidHalfsToString(value.low_128(), value.high_128(), uuid);
                            return TStringBuilder() << "Uuid(\"" << uuid.Str() << "\")";
                        }
                        default:
                            throw yexception() << "Failed to format ydb typed value, " << value.DebugString() << " is not supported for "
                                               << Type_PrimitiveTypeId_Name(typeId) << " type";
                    }
                    break;
                }
                case Ydb::Type::INTERVAL: {
                    const auto& value = typedValue.value();
                    switch (value.value_case()) {
                        case Ydb::Value::kInt64Value: {
                            auto intValue = value.int64_value();
                            Y_ENSURE(NUdf::IsValidLayoutValue<NUdf::TInterval>(intValue));
                            const auto duration = TDuration::MicroSeconds(
                                intValue < 0
                                    ? -static_cast<ui64>(intValue)
                                    : static_cast<ui64>(
                                          intValue));   // c++20, avoid signed overflow, handles Min<i64>() (though it's outside of Interval range)
                            return TStringBuilder()
                                   << FormatType(typedValue.type()) << "(\"" << (intValue < 0 ? "-" : "") << ToIso8601(duration) << "\")";
                        }
                        default:
                            throw yexception() << "Failed to format ydb typed value, " << value.DebugString() << " is not supported for "
                                               << Type_PrimitiveTypeId_Name(typeId) << " type";
                    }
                }
                case Ydb::Type::TIMESTAMP: {
                    const auto& value = typedValue.value();
                    switch (value.value_case()) {
                        case Ydb::Value::kInt64Value: {
                            auto intValue = value.int64_value();
                            Y_ENSURE(intValue >= 0 && NUdf::IsValidLayoutValue<NUdf::TTimestamp>(intValue));
                            const auto instant = TInstant::MicroSeconds(static_cast<ui64>(intValue));
                            return TStringBuilder() << FormatType(typedValue.type()) << "(\"" << instant << "\")";
                        }
                        default:
                            throw yexception() << "Failed to format ydb typed value, " << value.DebugString() << " is not supported for "
                                               << Type_PrimitiveTypeId_Name(typeId) << " type";
                    }
                }
                case Ydb::Type::DATE: {
                    const auto& value = typedValue.value();
                    switch (value.value_case()) {
                        case Ydb::Value::kUint32Value:
                            Y_ENSURE(NUdf::IsValidLayoutValue<NUdf::TDate>(value.uint32_value()));
                            return TStringBuilder() << FormatType(typedValue.type()) << "(\""
                                                    << TInstant::Days(value.uint32_value()).FormatGmTime("%Y-%m-%d") << "\")";
                        default:
                            throw yexception() << "Failed to format ydb typed value, " << value.DebugString() << " is not supported for "
                                               << Type_PrimitiveTypeId_Name(typeId) << " type";
                    }
                }
                default:
                    [[fallthrough]];
            }
        }
        default:
            // return TStringBuilder() << FormatType(typedValue.type()) << "(\"" << FormatValue(typedValue.value()) << "\")";
            return FormatValue(typedValue.value());
    }
}

TString FormatNull(const TExpression_TNull&) {
    return "NULL";
}

TString FormatCast(const TExpression::TCast& cast) {
    auto value = FormatExpression(cast.value());
    auto type = FormatType(cast.type());
    return TStringBuilder() << "CAST(" << value << " AS " << type << ")";
}

TString FormatUnwrap(const TExpression_TUnwrap& unwrap) {
    return TStringBuilder() << "Unwrap(" << FormatExpression(unwrap.operand()) << ")";
}

TString FormatMinOf(const TExpression_TMinOf& minOf) {
    TStringBuilder sb;
    sb << "MIN_OF(";

    bool isFirst = true;
    for (const auto& operand : minOf.operands()) {
        if (!isFirst) {
            sb << ", ";
        }
        sb << FormatExpression(operand);
        isFirst = false;
    }
    sb << ")";

    return sb;
}

TString FormatMaxOf(const TExpression_TMaxOf& maxOf) {
    TStringBuilder sb;
    sb << "MAX_OF(";

    bool isFirst = true;
    for (const auto& operand : maxOf.operands()) {
        if (!isFirst) {
            sb << ", ";
        }
        sb << FormatExpression(operand);
        isFirst = false;
    }
    sb << ")";

    return sb;
}

TString FormatCurrentUtcTimestamp(const TExpression_TCurrentUtcTimestamp& currentUtcTimestamp) {
    TStringBuilder sb;
    sb << "CurrentUtcTimestamp(";

    bool isFirst = true;
    for (const auto& operand : currentUtcTimestamp.operands()) {
        if (!isFirst) {
            sb << ", ";
        }
        sb << FormatExpression(operand);
        isFirst = false;
    }
    sb << ")";

    return sb;
}

TString FormatExpression(const TExpression& expression) {
    switch (expression.payload_case()) {
        case TExpression::PAYLOAD_NOT_SET:
            return {};
        case TExpression::kColumn:
            return NKikimr::QuoteYqlIdentifier(expression.column());
        case TExpression::kTypedValue:
            return FormatTypedValue(expression.typed_value());
        case TExpression::kArithmeticalExpression:
            return FormatArithmeticalExpression(expression.arithmetical_expression());
        case TExpression::kNull:
            return FormatNull(expression.null());
        case TExpression::kCoalesce:
            return FormatCoalesce(expression.coalesce());
        case TExpression::kIf:
            return FormatIfExpression(expression.if_());
        case TExpression::kCast:
            return FormatCast(expression.cast());
        case TExpression::kUnwrap:
            return FormatUnwrap(expression.unwrap());
        case TExpression::kStructMember:
            return FormatStructMember(expression.struct_member());
        case TExpression::kTupleNth:
            return FormatTupleNth(expression.tuple_nth());
        case TExpression::kListLookup:
            return FormatListLookup(expression.list_lookup());
        case TExpression::kDictLookup:
            return FormatDictLookup(expression.dict_lookup());
        case TExpression::kJsonExists:
            return FormatJsonExists(expression.json_exists());
        case TExpression::kJsonQuery:
            return FormatJsonQuery(expression.json_query());
        case TExpression::kJsonValue:
            return FormatJsonValue(expression.json_value());
        case TExpression::kMinOf:
            return FormatMinOf(expression.min_of());
        case TExpression::kMaxOf:
            return FormatMaxOf(expression.max_of());
        case TExpression::kCurrentUtcTimestamp:
            return FormatCurrentUtcTimestamp(expression.current_utc_timestamp());
        case TExpression::kPredicate:
            return FormatPredicate(expression.predicate());
        default:
            throw yexception() << "Failed to format expression, unimplemented payload_case " << static_cast<ui64>(expression.payload_case());
    }
}

TString FormatArithmeticalExpression(const TExpression_TArithmeticalExpression& expression) {
    TString operation;
    switch (expression.operation()) {
        case TExpression_TArithmeticalExpression::MUL:
            operation = " * ";
            break;
        case TExpression_TArithmeticalExpression::ADD:
            operation = " + ";
            break;
        case TExpression_TArithmeticalExpression::SUB:
            operation = " - ";
            break;
        case TExpression_TArithmeticalExpression::DIV:
            operation = " / ";
            break;
        case TExpression_TArithmeticalExpression::MOD:
            operation = " % ";
            break;
        case TExpression_TArithmeticalExpression::BIT_AND:
            operation = " & ";
            break;
        case TExpression_TArithmeticalExpression::BIT_OR:
            operation = " | ";
            break;
        case TExpression_TArithmeticalExpression::BIT_XOR:
            operation = " ^ ";
            break;
        default:
            throw yexception() << "ErrUnimplementedArithmeticalExpression, operation " << static_cast<ui64>(expression.operation());
    }

    auto left = FormatExpression(expression.left_value());
    auto right = FormatExpression(expression.right_value());
    return TStringBuilder() << "(" << left << operation << right << ")";
}

TString FormatNegation(const TPredicate_TNegation& negation) {
    auto pred = FormatPredicate(negation.operand());
    return "(NOT " + pred + ")";
}

TString FormatConjunction(const TPredicate_TConjunction& conjunction) {
    ui32 succeeded = 0;
    TStringStream stream;
    TString first;

    for (const auto& predicate : conjunction.operands()) {
        auto statement = FormatPredicate(predicate);

        if (succeeded > 0) {
            if (succeeded == 1) {
                stream << "(";
                stream << first;
            }
            stream << " AND ";
            stream << statement;
        } else {
            first = statement;
        }
        succeeded++;
    }

    if (succeeded == 0) {
        throw yexception() << "failed to format AND statement, no operands";
    }

    if (succeeded == 1) {
        stream << first;
    } else {
        stream << ")";
    }
    return stream.Str();
}

TString FormatDisjunction(const TPredicate_TDisjunction& disjunction) {
    TStringStream stream;
    TString first;
    ui32 cnt = 0;

    for (const auto& predicate : disjunction.operands()) {
        auto statement = FormatPredicate(predicate);

        if (cnt > 0) {
            if (cnt == 1) {
                stream << "(";
                stream << first;
            }

            stream << " OR ";
            stream << statement;
        } else {
            first = statement;
        }
        cnt++;
    }

    if (cnt == 0) {
        throw yexception() << "failed to format OR statement: no operands";
    }

    if (cnt == 1) {
        stream << first;
    } else {
        stream << ")";
    }

    return stream.Str();
}

template <typename TProto>
TString FormatCoalesce(const typename TProto::TCoalesce& coalesce, std::function<TString(const TProto&)> operandsCallback) {
    TStringStream stream;
    TString first;
    ui32 cnt = 0;

    for (const auto& predicate : coalesce.operands()) {
        auto statement = operandsCallback(predicate);

        if (cnt > 0) {
            if (cnt == 1) {
                stream << "COALESCE(";
                stream << first;
            }

            stream << ", ";
            stream << statement;
        } else {
            first = statement;
        }
        cnt++;
    }

    if (cnt == 0) {
        throw yexception() << "failed to format COALESCE statement: no operands";
    }

    if (cnt == 1) {
        stream << first;
    } else {
        stream << ")";
    }

    return stream.Str();
}

TString FormatCoalesce(const TExpression::TCoalesce& coalesce) {
    return FormatCoalesce<TExpression>(coalesce, &FormatExpression);
}

TString FormatCoalesce(const TPredicate::TCoalesce& coalesce) {
    return FormatCoalesce<TPredicate>(coalesce, &FormatPredicate);
}

TString FormatIfExpression(const TExpression::TIf& sqlIf) {
    TStringStream stream;
    stream << "IF(" << FormatPredicate(sqlIf.predicate());
    stream << ", " << FormatExpression(sqlIf.then_expression());
    stream << ", " << FormatExpression(sqlIf.else_expression()) << ")";
    return stream.Str();
}

TString FormatIfPredicate(const TPredicate::TIf& sqlIf) {
    TStringStream stream;
    stream << "IF(" << FormatPredicate(sqlIf.predicate());
    stream << ", " << FormatPredicate(sqlIf.then_predicate());
    stream << ", " << FormatPredicate(sqlIf.else_predicate()) << ")";
    return stream.Str();
}

TString FormatIsNull(const TPredicate_TIsNull& isNull) {
    auto statement = FormatExpression(isNull.value());
    return "(" + statement + " IS NULL)";
}

TString FormatIsNotNull(const TPredicate_TIsNotNull& isNotNull) {
    auto statement = FormatExpression(isNotNull.value());
    return "(" + statement + " IS NOT NULL)";
}

TString FormatComparison(TPredicate_TComparison comparison) {
    TString operation;

    auto left = FormatExpression(comparison.left_value());
    auto right = FormatExpression(comparison.right_value());

    // Distinct branch handling LIKE operator
    switch (comparison.operation()) {
        case TPredicate_TComparison::STARTS_WITH:
            return TStringBuilder() << "StartsWith(" << left << ", " << right << ")";
        case TPredicate_TComparison::ENDS_WITH:
            return TStringBuilder() << "EndsWith(" << left << ", " << right << ")";
        case TPredicate_TComparison::CONTAINS:
            return TStringBuilder() << "String::Contains(" << left << ", " << right << ")";
        default:
            break;
    }

    // General comparisons
    switch (comparison.operation()) {
        case TPredicate_TComparison::L:
            operation = " < ";
            break;
        case TPredicate_TComparison::LE:
            operation = " <= ";
            break;
        case TPredicate_TComparison::EQ:
            operation = " = ";
            break;
        case TPredicate_TComparison::NE:
            operation = " <> ";
            break;
        case TPredicate_TComparison::GE:
            operation = " >= ";
            break;
        case TPredicate_TComparison::G:
            operation = " > ";
            break;
        case TPredicate_TComparison::IND:
            operation = " IS NOT DISTINCT FROM ";
            break;
        case TPredicate_TComparison::ID:
            operation = " IS DISTINCT FROM ";
            break;
        default:
            throw yexception() << "UnimplementedOperation, operation " << static_cast<ui64>(comparison.operation());
    }

    return TStringBuilder() << "(" << left << operation << right << ")";
}

TString FormatIn(const TPredicate_TIn& in) {
    auto value = FormatExpression(in.value());
    TStringStream list;
    for (const auto& expr : in.set()) {
        if (!list.empty()) {
            list << ", ";
        } else {
            list << "(" << value << " IN (";
        }
        list << FormatExpression(expr);
    }

    if (list.empty()) {
        throw yexception() << "failed to format IN statement, no operands";
    }

    list << "))";
    return list.Str();
}

TString FormatRegexp(const TPredicate::TRegexp& regexp) {
    const auto& value = FormatExpression(regexp.value());
    const auto& pattern = FormatExpression(regexp.pattern());
    return TStringBuilder() << "(" << value << " REGEXP " << pattern << ")";
}

TString FormatLike(const TPredicate::TLike& like) {
    const auto& value = FormatExpression(like.value());
    const auto& pattern = FormatExpression(like.pattern());
    auto ret = TStringBuilder() << "(" << value << (like.case_sensitive() ? " LIKE " : " ILIKE ") << pattern;
    if (like.has_escape()) {
        const auto& escape = FormatExpression(like.escape());
        ret << " ESCAPE " << escape;
    }
    ret << ")";
    return std::move(ret);
}

TString FormatPredicate(const TPredicate& predicate) {
    switch (predicate.payload_case()) {
        case TPredicate::PAYLOAD_NOT_SET:
            return {};
        case TPredicate::kNegation:
            return FormatNegation(predicate.negation());
        case TPredicate::kConjunction:
            return FormatConjunction(predicate.conjunction());
        case TPredicate::kDisjunction:
            return FormatDisjunction(predicate.disjunction());
        case TPredicate::kCoalesce:
            return FormatCoalesce(predicate.coalesce());
        case TPredicate::kIf:
            return FormatIfPredicate(predicate.if_());
        case TPredicate::kIsNull:
            return FormatIsNull(predicate.is_null());
        case TPredicate::kIsNotNull:
            return FormatIsNotNull(predicate.is_not_null());
        case TPredicate::kComparison:
            return FormatComparison(predicate.comparison());
        case TPredicate::kBoolExpression:
            return FormatExpression(predicate.bool_expression().value());
        case TPredicate::kIn:
            return FormatIn(predicate.in());
        case TPredicate::kRegexp:
            return FormatRegexp(predicate.regexp());
        case TPredicate::kLike:
            return FormatLike(predicate.like());
        default:
            throw yexception() << "UnimplementedPredicateType, payload_case " << static_cast<ui64>(predicate.payload_case());
    }
}

bool IsEmptyFilterPredicate(const TCoLambda& lambda) {
    auto maybeBool = lambda.Body().Maybe<TCoBool>();
    if (!maybeBool) {
        return false;
    }
    return TStringBuf(maybeBool.Cast().Literal()) == "true"sv;
}

bool SerializeFilterPredicate(TExprContext& ctx, const TExprBase& predicateBody, const TCoArgument& predicateArgument,
    NConnector::NApi::TPredicate* proto, TStringBuilder& err) {
    TSerializationContext serializationContext = { .Arg = predicateArgument, .Err = err, .Ctx = ctx };
    return SerializePredicate(predicateBody, proto, serializationContext, 0);
}

bool SerializeFilterPredicate(TExprContext& ctx, const TCoLambda& predicate, TPredicate* proto, TStringBuilder& err) {
    return SerializeFilterPredicate(ctx, predicate.Body(), predicate.Args().Arg(0), proto, err);
}

bool SerializeWatermarkExpr(TExprContext& ctx, const TCoLambda& predicate, TExpression* proto, TStringBuilder& err) {
    TSerializationContext serializationContext = { .Arg = predicate.Args().Arg(0), .Err = err, .Ctx = ctx };
    return SerializeExpression(predicate.Body(), proto, serializationContext, 0);
}
}   // namespace NYql
