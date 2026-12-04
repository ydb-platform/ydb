#include "row_expression_determinism.h"
#include "generated_column.h"

#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/minikql/mkql_function_registry.h>

#include <util/string/builder.h>

#include <algorithm>

namespace NYql {
namespace {

using EResult = ERowExpressionDeterminism;

TStringBuf NonRepeatableOperation(const TExprNode& node) {
    if (node.IsWorld()) {
        return "World";
    }

    if (node.IsCallable("WithSideEffectsMode") && node.ChildrenSize() == 2
        && node.Tail().IsAtom({"General", "SemilatticeRT"}))
    {
        return "WithSideEffectsMode";
    }

    if (NNodes::TCoNonDeterministicBase::Match(&node) || IsNonRowColumnNode(node)
        || node.IsCallable({"ListSample", "ListSampleN", "ListShuffle", "Parameter", "CurrentActorId",
            "HostRuntimeSetting", "UdfRuntimeSetting", "KqlSequencer", "WithContext"}))
    {
        return node.Content();
    }

    if (node.IsCallable({"SqlCall", "Udf"}) && node.ChildrenSize()
        && node.Head().IsAtom() && node.Head().Content() == "Knn.ApplyRemoteEmbedder")
    {
        return "Knn.ApplyRemoteEmbedder";
    }

    return {};
}

bool IsReviewedCallable(const TExprNode& node) {
    static const THashSet<TStringBuf> callables = {
        // Scalar operations and comparisons
        "+", "-", "*", "/", "%", "+MayWarn", "-MayWarn", "*MayWarn", "/MayWarn", "%MayWarn",
        "Add", "Sub", "Mul", "Div", "Mod", "Plus", "Minus", "Abs",
        "CheckedAdd", "CheckedSub", "CheckedMul", "CheckedDiv", "CheckedMod", "CheckedMinus",
        "BitAnd", "BitOr", "BitXor", "BitNot", "ShiftLeft", "ShiftRight", "RotLeft", "RotRight",
        "<", "<=", ">", ">=", "==", "!=", "Less", "LessOrEqual", "Greater", "GreaterOrEqual",
        "Equals", "NotEquals", "AggrEquals", "AggrNotEquals", "IsDistinctFrom", "IsNotDistinctFrom",
        "And", "Or", "Xor", "Not", "Min", "Max", "Concat", "SqlConcat", "Substring", "Size",
        "StartsWith", "EndsWith", "StringContains", "ByteAt", "Find", "RFind", "ToBytes", "FromBytes",
        "AddTimezone", "TimezoneId",

        // Optional values, casts and type descriptors
        "If", "IfStrict", "IfPresent", "Exists", "Coalesce", "NullIf", "Just", "Nothing", "Null", "Void",
        "SafeCast", "StrictCast", "BitCast", "Convert", "Decimal", "DataType", "PgType", "NullType", "VoidType",
        "OptionalType", "ListType", "DictType", "TupleType", "StructType", "VariantType", "CallableType", "ResourceType",
        "TypeOf", "ListItemType", "DictKeyType", "DictPayloadType", "OptionalItemType", "TupleElementType",
        "StructMemberType", "EnsureType", "EnsureConvertibleTo", "EnsureTupleSize",

        // Constructors, projections and local collections
        "AsTuple", "AsStruct", "AsStructUnordered", "AsList", "AsListMayWarn", "AsListStrict", "List",
        "AsDict", "AsDictMayWarn",
        "AsDictStrict", "Dict", "EmptyList", "EmptyDict", "AsSet", "AsSetMayWarn", "AsSetStrict",
        "Member", "Nth", "SqlAccess",
        "Variant", "VariantItem", "Guess", "Visit", "AddMember", "ReplaceMember", "RemoveMember",
        "ForceRemoveMember", "StructMembers", "Length", "HasItems", "Lookup", "Contains",
        "SqlBetween", "ListMap", "ListFlatMap", "ListFilter", "Map", "FlatMap", "Filter",
        "ListSum", "ListAvg", "ListMin", "ListMax", "ListAny", "ListAll", "ListHas", "ListConcat",
        "ListFold", "ListFold1", "ListFoldMap", "ListFold1Map", "ListHead", "ListLast", "ListReverse",
        "ListSkip", "ListTake", "ListSort", "ListTakeWhile", "ListSkipWhile", "ListTakeWhileInclusive",
        "ListSkipWhileInclusive", "ListFromRange", "ListExtract", "ListZip", "ListZipAll", "ListEnumerate",
        "ListCollect", "ListNotNull", "ListFlatten", "ListUniqStable", "ListExtend", "ListExtendStrict",
        "Append", "Prepend", "ToList", "ToOptional",

        // SQL JSON operations and application metadata
        "JsonExists", "JsonValue", "JsonQuery", "JsonVariables", "DependsOn", "AssumeStrict", "PositionalArgs",
        "AssumeNonStrict", "WithOptionalArgs",
    };

    return (NNodes::TCoDataCtor::Match(&node) && node.ChildrenSize() == 1 && node.Head().IsAtom())
        || callables.contains(node.Content());
}

bool HasDefaultUdfConfiguration(const TExprNode& node) {
    if (node.IsCallable("SqlCall")) {
        return node.ChildrenSize() == 2;
    }
    if (node.ChildrenSize() == 1) {
        return true;
    }

    if (node.ChildrenSize() < 2 || !node.Child(1)->IsCallable("Void")
        || (node.ChildrenSize() >= 4 && !node.Child(3)->IsAtom("")))
    {
        return false;
    }
    if (node.ChildrenSize() <= 4) {
        return true;
    }

    if (node.ChildrenSize() != 8 || !node.Child(6)->IsAtom("") || !node.Child(7)->IsList())
    {
        return false;
    }

    return std::all_of(node.Child(7)->Children().begin(), node.Child(7)->Children().end(), [](const auto& setting) {
        return setting->IsList() && setting->ChildrenSize() && setting->Head().IsAtom()
            && setting->Head().IsAtom({"strict", "blocks", "minLang", "maxLang"});
    });
}

bool HasJsonArgument(const TExprNode& udf) {
    const auto type = udf.GetTypeAnn();
    if (!type || type->GetKind() != ETypeAnnotationKind::Callable) {
        return false;
    }

    const auto& args = type->Cast<TCallableExprType>()->GetArguments();
    if (args.empty()) {
        return false;
    }

    const auto* argType = RemoveOptionalType(args.front().Type);
    return argType->GetKind() == ETypeAnnotationKind::Data
        && argType->Cast<TDataExprType>()->GetSlot() == NKikimr::NUdf::EDataSlot::Json;
}

bool IsReviewedUdf(const TExprNode& node, TStringBuf name) {
    static const THashSet<TStringBuf> methods = {
        "String.AsciiToLower", "Unicode.ToLower", "Unicode.ToUpper",
        "Digest.Crc32c", "Math.IsFinite", "DateTime2.ToSeconds", "Re2.IsValidRegexp",
        "Json2.Parse", "Json2.SqlExists", "Json2.JsonDocumentSqlExists", "Json2.DoubleAsJsonNode",
        "Json2.Utf8AsJsonNode", "Json2.BoolAsJsonNode", "Json2.JsonAsJsonNode",
        "Yson2.Lookup", "Yson2.Options",
    };

    // The Json overload parses input already validated by the same JSON reader.
    return methods.contains(name) || (name == "Yson2.ParseJson" && HasJsonArgument(node));
}

bool IsTrustedUdf(const TExprNode& node, TStringBuf name, const TTypeAnnotationContext* types) {
    if (!IsReviewedUdf(node, name) || !types || !types->UdfResolver || !HasDefaultUdfConfiguration(node)) {
        return false;
    }

    const TStringBuf module = name.Before('.');
    if (types->UdfModules.contains(module)) {
        return false;
    }

    auto binding = types->UdfResolver->GetSystemModulePath(module);
    const TString staticPath = TStringBuilder() << NKikimr::NMiniKQL::StaticModulePrefix << module;
    return binding && binding->Path == staticPath;
}

TStringBuf GetUdfName(const TExprNode& node) {
    return node.ChildrenSize() && node.Head().IsAtom() ? node.Head().Content() : TStringBuf("<unknown>");
}

bool IsUdf(const TExprNode& node) {
    return node.IsCallable({"SqlCall", "Udf", "ScriptUdf"});
}

bool HasErrorHandler(const TExprNode& node, size_t index) {
    return index < node.ChildrenSize() && node.Child(index)->IsAtom("Error");
}

bool JsonValueErrorDefaultMayFail(const TExprNode& node) {
    const auto result = node.GetTypeAnn();
    if (!result || node.ChildrenSize() <= NNodes::TCoJsonValue::idx_OnError) {
        return false;
    }

    const auto fallback = node.Child(NNodes::TCoJsonValue::idx_OnError)->GetTypeAnn();
    return fallback && fallback->GetKind() != ETypeAnnotationKind::Null
        && (CastResult<false>(RemoveOptionalType(fallback), RemoveOptionalType(result)) & NKikimr::NUdf::ECastOptions::MayFail);
}

TStringBuf JsonErrorOperation(const TExprNode& node) {
    using namespace NNodes;

    if (node.ChildrenSize() > TCoJsonQueryBase::idx_JsonPath) {
        const auto& path = *node.Child(TCoJsonQueryBase::idx_JsonPath);
        if (!path.IsCallable("Utf8") || path.ChildrenSize() != 1 || !path.Head().IsAtom()) {
            return "non-literal JSON path";
        }
    }

    if (node.IsCallable("JsonExists") && node.ChildrenSize() == TCoJsonExists::idx_OnError) {
        return "JSON_EXISTS ERROR ON ERROR";
    }
    if (node.IsCallable("JsonValue")) {
        if (HasErrorHandler(node, TCoJsonValue::idx_OnEmptyMode)) {
            return "JSON_VALUE ERROR ON EMPTY";
        }
        if (HasErrorHandler(node, TCoJsonValue::idx_OnErrorMode)) {
            return "JSON_VALUE ERROR ON ERROR";
        }
        if (JsonValueErrorDefaultMayFail(node)) {
            return "JSON_VALUE DEFAULT ON ERROR conversion";
        }
    }
    if (node.IsCallable("JsonQuery")) {
        if (HasErrorHandler(node, TCoJsonQuery::idx_OnEmpty)) {
            return "JSON_QUERY ERROR ON EMPTY";
        }
        if (HasErrorHandler(node, TCoJsonQuery::idx_OnError)) {
            return "JSON_QUERY ERROR ON ERROR";
        }
    }

    return {};
}

TStringBuf ErrorOperation(const TExprNode& node) {
    if (node.IsCallable("EnsureWarn")) {
        return "Ensure";
    }
    if (node.IsCallable({"Unwrap", "Ensure", "RaiseError", "Error", "FailMe"})) {
        return node.Content();
    }
    if (node.IsCallable("Replicate")) {
        return "ListReplicate";
    }
    if (node.IsCallable({"SqlCall", "Udf"})) {
        const auto name = GetUdfName(node);
        if (name == "Json2.CompilePath" || name == "Json2.SqlTryExists" || name == "Json2.JsonDocumentSqlTryExists"
            || name == "Re2.Match" || name == "Re2.Grep" || name == "Re2.PatternFromLike")
        {
            return name;
        }
    }
    if (NNodes::TCoJsonQueryBase::Match(&node)) {
        return JsonErrorOperation(node);
    }

    return {};
}

bool HasUnreviewedPgOverload(const TExprNode& node) {
    if (node.IsCallable({"PgCall", "PgOp", "PgCast", "PgConst", "PgResolvedCall", "PgResolvedCallCtx",
        "PgResolvedOp", "PgAnyResolvedOp", "PgAllResolvedOp"}))
    {
        return true;
    }

    if (!NNodes::TCoCompare::Match(&node) && !node.IsCallable({"Min", "Max", "AggrMin", "AggrMax",
        "ListHas", "Contains", "Lookup", "ToDict", "Dict", "AsDict", "Sort", "Top", "TopSort", "UniqStable"}))
    {
        return false;
    }

    struct TPgVisitor : TDefaultTypeAnnotationVisitor {
        bool Found = false;

        void Visit(const TPgExprType&) override {
            Found = true;
        }
    };

    for (const auto& child : node.Children()) {
        if (const auto type = child->GetTypeAnn()) {
            TPgVisitor visitor;
            type->Accept(visitor);
            if (visitor.Found) {
                return true;
            }
        }
    }

    return false;
}

const TExprNode& UnwrapCallee(const TExprNode& node) {
    if ((node.IsCallable({"AssumeStrict", "AssumeNonStrict"}) && node.ChildrenSize() == 1)
        || (node.IsCallable("WithOptionalArgs") && node.ChildrenSize() == 2))
    {
        return UnwrapCallee(node.Head());
    }
    return node;
}

struct TScope {
    const TScope* Parent = nullptr;
    const TExprNode* Arguments = nullptr;
    const TExprNode* Application = nullptr;
    TNodeSet Visited;

    std::pair<const TScope*, size_t> FindBinder(const TExprNode& argument) const {
        for (auto scope = this; scope && scope->Arguments; scope = scope->Parent) {
            for (size_t i = 0; i < scope->Arguments->ChildrenSize(); ++i) {
                if (scope->Arguments->Child(i) == &argument) {
                    return {scope, i};
                }
            }
        }
        return {nullptr, 0};
    }
};

bool HasKnownCallee(const TExprNode& node, const TScope& scope) {
    const auto& callee = UnwrapCallee(node);
    if (!callee.IsArgument()) {
        return callee.IsLambda() || callee.IsCallable("Udf");
    }

    const auto [binder, index] = scope.FindBinder(callee);
    return binder && binder->Application && index + 1 < binder->Application->ChildrenSize()
        && HasKnownCallee(*binder->Application->Child(index + 1), *binder->Parent);
}

class TRowExpressionAnalyzer {
public:
    TRowExpressionAnalyzer(const TExprNode& rowArg, const TTypeAnnotationContext* types)
        : RowArg(rowArg)
        , Types(types)
    {}

    TRowExpressionFinding Analyze(const TExprNode& body) {
        TScope scope;
        Visit(body, scope);
        return std::move(Finding);
    }

private:
    void Record(EResult result, const TExprNode& node, TString reason) {
        if (result > Finding.Result) {
            Finding = {result, &node, std::move(reason)};
        }
    }

    void Classify(const TExprNode& node, const TScope& scope) {
        if (const auto operation = NonRepeatableOperation(node); !operation.empty()) {
            Record(EResult::ContainsNonRepeatableOperation, node, TString(operation));
        } else if (node.IsArgument() && (&node == &RowArg || !scope.FindBinder(node).first)) {
            Record(EResult::Unknown, node, &node == &RowArg ? "whole-row reference" : "unbound argument");
        } else if (IsUdf(node)) {
            const auto name = GetUdfName(node);
            if (node.IsCallable("ScriptUdf") || !IsTrustedUdf(node, name, Types)) {
                Record(EResult::Unknown, node, TStringBuilder() << "UDF " << name);
            }
        } else if (node.IsCallable({"Apply", "NamedApply"})) {
            if (!node.ChildrenSize() || !HasKnownCallee(node.Head(), scope)) {
                Record(EResult::Unknown, node, "indirect callable");
            }
        } else if (node.IsCallable() && !IsReviewedCallable(node)) {
            Record(EResult::Unknown, node, TString(node.Content()));
        }
    }

    void Visit(const TExprNode& node, TScope& scope, const TExprNode* application = nullptr) {
        if (Finding.Result == EResult::ContainsNonRepeatableOperation || (!application && !scope.Visited.insert(&node).second)
            || IsColumnReference(node, &RowArg))
        {
            return;
        }

        if (node.IsCallable("TypeOf") && node.ChildrenSize() == 1) {
            return;
        }

        Classify(node, scope);
        if (node.IsLambda()) {
            TScope nested{.Parent = &scope, .Arguments = node.Child(0), .Application = application, .Visited = {}};
            for (size_t i = 1; i < node.ChildrenSize(); ++i) {
                Visit(*node.Child(i), nested);
            }
        } else {
            for (size_t i = 0; i < node.ChildrenSize(); ++i) {
                const auto& child = *node.Child(i);
                const auto* directCall = i == 0 && node.IsCallable("Apply") && UnwrapCallee(child).IsLambda() ? &node : nullptr;
                Visit(child, scope, i == 0 && application ? application : directCall);
            }
        }

        if (node.HasSideEffects()) {
            Record(EResult::ContainsNonRepeatableOperation, node, "side effects");
        }
    }

    const TExprNode& RowArg;
    const TTypeAnnotationContext* Types;
    TRowExpressionFinding Finding;
};

} // namespace

TRowExpressionFinding AnalyzeRowExpression(const TExprNode& body, const TExprNode& rowArg,
    const TTypeAnnotationContext* types)
{
    TRowExpressionFinding finding;
    VisitExpr(body, [&](const TExprNode& node) {
        if (finding.Node) {
            return false;
        }
        if (const auto operation = ErrorOperation(node); !operation.empty()) {
            finding = {EResult::ContainsErrorOperation, &node, TString(operation)};
            return false;
        }
        return true;
    });
    if (finding.Node) {
        return finding;
    }

    return TRowExpressionAnalyzer(rowArg, types).Analyze(body);
}

TRowExpressionFinding CheckResolvedRowExpression(const TExprNode& body, const TTypeAnnotationContext* types) {
    TRowExpressionFinding finding;
    VisitExpr(body, [&](const TExprNode& node) {
        if (finding.Result >= EResult::ContainsNonRepeatableOperation) {
            return false;
        }

        if (const auto operation = ErrorOperation(node); !operation.empty()) {
            finding = {EResult::ContainsErrorOperation, &node, TString(operation)};
            return false;
        }
        if (const auto operation = NonRepeatableOperation(node); !operation.empty()) {
            finding = {EResult::ContainsNonRepeatableOperation, &node, TString(operation)};
        } else if (node.HasSideEffects() && std::none_of(node.Children().begin(), node.Children().end(),
            [](const auto& child) { return child->HasSideEffects(); }))
        {
            finding = {EResult::ContainsNonRepeatableOperation, &node, "side effects"};
        } else if (!finding.Node) {
            if (HasUnreviewedPgOverload(node)) {
                finding = {EResult::Unknown, &node, TStringBuilder() << "PostgreSQL operation " << node.Content()};
            } else if (IsUdf(node) && (node.IsCallable("ScriptUdf") || !IsTrustedUdf(node, GetUdfName(node), types))) {
                finding = {EResult::Unknown, &node, TStringBuilder() << "UDF " << GetUdfName(node)};
            }
        }
        return true;
    });

    return finding;
}

bool ReportGeneratedColumnDeterminism(const TRowExpressionFinding& finding, TStringBuf columnName, TExprContext& ctx) {
    if (finding.Result == EResult::RowDeterministic) {
        return true;
    }

    TStringBuilder message;
    message << "Generated column " << columnName << " expression ";
    if (finding.Result == EResult::ContainsErrorOperation) {
        message << "contains an operation that can raise an error: ";
    } else if (finding.Result == EResult::ContainsNonRepeatableOperation) {
        message << "must be deterministic, but it contains a non-repeatable operation: ";
    } else {
        message << "must be deterministic, but there is no determinism contract for ";
    }

    ctx.AddError(TIssue(ctx.GetPosition(finding.Node->Pos()), message << finding.Reason));
    return false;
}

} // namespace NYql
