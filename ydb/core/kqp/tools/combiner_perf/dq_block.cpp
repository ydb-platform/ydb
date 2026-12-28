#include "dq_block.h"

#include "factories.h"
#include "kqp_setup.h"
#include "perf_counters.h"
#include "subprocess.h"

#include <ydb/library/yql/dq/comp_nodes/ut/utils/preallocated_spiller.h>

#include <yql/essentials/ast/yql_ast.h>
#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/type_ann/type_ann_core.h>
#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/minikql/computation/mkql_block_impl.h>
#include <yql/essentials/minikql/computation/mkql_block_reader.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/providers/common/arrow_resolve/yql_simple_arrow_resolver.h>
#include <yql/essentials/providers/common/mkql/yql_provider_mkql.h>
#include <yql/essentials/providers/common/udf_resolve/yql_simple_udf_resolver.h>
#include <yql/essentials/public/udf/udf_string.h>
#include <yql/essentials/utils/log/log.h>

#include <arrow/api.h>
#include <arrow/compute/api.h>
#include <arrow/io/file.h>
#include <parquet/arrow/reader.h>

#include <util/stream/file.h>
#include <util/stream/output.h>
#include <util/string/cast.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstring>
#include <limits>
#include <memory>
#include <numeric>
#include <random>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>

namespace NKikimr::NMiniKQL {
namespace {

using NUdf::EDataSlot;
using NUdf::TUnboxedValue;
using NUdf::TUnboxedValuePod;

struct TDqBlockColumn {
    std::string Name;
    EDataSlot Slot;
    bool Optional;
};

struct TDqBlockBatch {
    std::vector<std::shared_ptr<arrow::Array>> Columns;
    size_t Rows = 0;
};

struct TDqBlockData {
    std::vector<TDqBlockColumn> Columns;
    std::vector<TDqBlockBatch> Batches;
    size_t Rows = 0;
};

enum class EAggregationKind {
    Sum,
    Count,
    Avg,
};

struct TAggregation {
    EAggregationKind Kind;
    size_t Column = 0;
    bool NewRbo = false;
    bool CountColumn = false;
    TString Finalizer = "identity";
};

struct TInputTransformAst {
    NYql::TExprContext ExprContext;
    NYql::TExprNode::TPtr InputTransform;
};

struct TAggregationAst : TInputTransformAst {
    std::array<NYql::TExprNode::TPtr, 4> Lambdas;
    std::vector<EDataSlot> OutputSlots;
    size_t KeyWidth = 0;
};

bool IsAstLambda(const NYql::TAstNode& node)
{
    return node.IsList() && node.GetChildrenCount() > 0 &&
        node.GetChild(0)->IsAtom() && node.GetChild(0)->GetContent() == "lambda";
}

bool IsAstEmptyList(const NYql::TAstNode& node)
{
    if (node.IsList() && node.GetChildrenCount() == 0) {
        return true;
    }
    return node.IsList() && node.GetChildrenCount() == 2 &&
        node.GetChild(0)->IsAtom() && node.GetChild(0)->GetContent() == "quote" &&
        node.GetChild(1)->IsList() && node.GetChild(1)->GetChildrenCount() == 0;
}

size_t ParseAstKeyWidth(const NYql::TAstNode& node)
{
    Y_ENSURE(node.IsList() && node.GetChildrenCount() == 2 &&
        node.GetChild(0)->IsAtom() && node.GetChild(0)->GetContent() == "Uint64",
        "Aggregation AST key width must be a Uint64 literal");
    const auto* quoted = node.GetChild(1);
    Y_ENSURE(quoted->IsList() && quoted->GetChildrenCount() == 2 &&
        quoted->GetChild(0)->IsAtom() && quoted->GetChild(0)->GetContent() == "quote" &&
        quoted->GetChild(1)->IsAtom(),
        "Aggregation AST key width must be a Uint64 literal");
    const auto value = quoted->GetChild(1)->GetContent();
    size_t result;
    Y_ENSURE(TryFromString(value, result), "Invalid aggregation AST key width: " << value);
    return result;
}

std::vector<NYql::TAstNode*> ExtractAstTuple(NYql::TAstNode& root)
{
    NYql::TAstNode* list = nullptr;
    size_t firstItem = 0;
    if (root.IsList() && root.GetChildrenCount() > 0 &&
        root.GetChild(0)->IsAtom() && root.GetChild(0)->GetContent() == "AsTuple") {
        list = &root;
        firstItem = 1;
    } else if (root.IsList() && root.GetChildrenCount() == 2 &&
        root.GetChild(0)->IsAtom() && root.GetChild(0)->GetContent() == "quote" &&
        root.GetChild(1)->IsList()) {
        list = root.GetChild(1);
    }
    Y_ENSURE(list, "Custom AST must be an AsTuple or a quoted list");
    Y_ENSURE(list->GetChildrenCount() == firstItem + 6,
        "Custom AST must contain an input transform, four aggregation lambdas, and a key width");

    std::vector<NYql::TAstNode*> result;
    result.reserve(6);
    for (size_t i = 0; i < 6; ++i) {
        result.push_back(list->GetChild(firstItem + i));
    }
    return result;
}

NYql::TAstNode* ExtractInputTransformAst(NYql::TAstNode& root)
{
    if (IsAstLambda(root) || IsAstEmptyList(root)) {
        return &root;
    }

    NYql::TAstNode* list = nullptr;
    size_t firstItem = 0;
    if (root.IsList() && root.GetChildrenCount() > 0 &&
        root.GetChild(0)->IsAtom() && root.GetChild(0)->GetContent() == "AsTuple") {
        list = &root;
        firstItem = 1;
    } else if (root.IsList() && root.GetChildrenCount() == 2 &&
        root.GetChild(0)->IsAtom() && root.GetChild(0)->GetContent() == "quote" &&
        root.GetChild(1)->IsList()) {
        auto* quoted = root.GetChild(1);
        if (IsAstLambda(*quoted) || IsAstEmptyList(*quoted)) {
            return quoted;
        }
        list = quoted;
    }
    Y_ENSURE(list, "Input transform AST must be a lambda, an AsTuple, or a quoted list");
    Y_ENSURE(list->GetChildrenCount() > firstItem,
        "Input transform AST tuple must contain an input transform");
    return list->GetChild(firstItem);
}

NYql::TExprNode::TPtr CompileAstLambda(
    NYql::TAstNode& lambda,
    NYql::TAstParseResult& ast,
    NYql::TExprContext& exprContext,
    TStringBuf name,
    const std::string& path)
{
    // CompileExpr expects a statement program.
    auto* returnAtom = NYql::TAstNode::NewAtom(lambda.GetPosition(), "return", *ast.Pool);
    auto* returnStatement = NYql::TAstNode::NewList(
        lambda.GetPosition(), *ast.Pool, returnAtom, &lambda);
    auto* lambdaProgram = NYql::TAstNode::NewList(
        lambda.GetPosition(), *ast.Pool, returnStatement);
    NYql::TExprNode::TPtr result;
    Y_ENSURE(NYql::CompileExpr(*lambdaProgram, result, exprContext, nullptr, nullptr),
        "Cannot compile " << name << " lambda from " << path << ": "
            << exprContext.IssueManager.GetIssues().ToString());
    Y_ENSURE(result->IsLambda(), "Custom AST " << name << " item did not compile to a lambda");
    return result;
}

THolder<TAggregationAst> LoadAggregationAst(const std::string& path)
{
    TString source = TFileInput(path).ReadAll();
    const size_t first = source.find_first_not_of(" \t\r\n");
    const bool quotedRoot = first != TString::npos && source[first] == '\'';
    if (quotedRoot) {
        source = TStringBuilder() << "(return " << source << ')';
    }
    auto ast = NYql::ParseAst(source, nullptr, TString(path));
    Y_ENSURE(ast.IsOk(), "Cannot parse custom AST " << path << ": " << ast.Issues.ToString());
    auto* root = ast.Root;
    if (quotedRoot) {
        Y_ENSURE(root->IsList() && root->GetChildrenCount() == 2 &&
            root->GetChild(0)->IsAtom() && root->GetChild(0)->GetContent() == "return",
            "Cannot unwrap quoted custom AST root");
        root = root->GetChild(1);
    }
    auto result = MakeHolder<TAggregationAst>();
    const auto items = ExtractAstTuple(*root);
    if (!IsAstEmptyList(*items[0])) {
        Y_ENSURE(IsAstLambda(*items[0]), "Custom AST input transform is neither a lambda nor an empty list");
        result->InputTransform = CompileAstLambda(
            *items[0], ast, result->ExprContext, "input transform", path);
    }
    for (size_t i = 0; i < result->Lambdas.size(); ++i) {
        Y_ENSURE(IsAstLambda(*items[i + 1]), "Custom AST aggregation item " << i << " is not a lambda");
        result->Lambdas[i] = CompileAstLambda(
            *items[i + 1], ast, result->ExprContext,
            TStringBuilder() << "aggregation item " << i, path);
    }
    result->KeyWidth = ParseAstKeyWidth(*items[5]);
    return result;
}

THolder<TInputTransformAst> LoadInputTransformAst(const std::string& path)
{
    TString source = TFileInput(path).ReadAll();
    const size_t first = source.find_first_not_of(" \t\r\n");
    const bool quotedRoot = first != TString::npos && source[first] == '\'';
    if (quotedRoot) {
        source = TStringBuilder() << "(return " << source << ')';
    }
    auto ast = NYql::ParseAst(source, nullptr, TString(path));
    Y_ENSURE(ast.IsOk(), "Cannot parse input transform AST " << path << ": " << ast.Issues.ToString());
    auto* root = ast.Root;
    if (quotedRoot) {
        Y_ENSURE(root->IsList() && root->GetChildrenCount() == 2 &&
            root->GetChild(0)->IsAtom() && root->GetChild(0)->GetContent() == "return",
            "Cannot unwrap quoted input transform AST root");
        root = root->GetChild(1);
    }

    auto result = MakeHolder<TInputTransformAst>();
    auto* inputTransform = ExtractInputTransformAst(*root);
    if (!IsAstEmptyList(*inputTransform)) {
        Y_ENSURE(IsAstLambda(*inputTransform),
            "Input transform AST item is neither a lambda nor an empty list");
        result->InputTransform = CompileAstLambda(
            *inputTransform, ast, result->ExprContext, "input transform", path);
    }
    return result;
}

void EnsureLambdaArity(const NYql::TExprNode& lambda, size_t expected, TStringBuf name)
{
    Y_ENSURE(lambda.Head().ChildrenSize() == expected,
        name << " lambda expects " << lambda.Head().ChildrenSize()
             << " arguments, but the caller supplies " << expected);
}

void PrepareAstLambda(
    NYql::TExprNode::TPtr& lambda,
    const TRuntimeNode::TList& args,
    TStringBuf name,
    IFunctionRegistry& functionRegistry,
    NYql::TExprContext& exprContext)
{
    EnsureLambdaArity(*lambda, args.size(), name);

    std::vector<const NYql::TTypeAnnotationNode*> argumentTypes;
    argumentTypes.reserve(args.size());
    for (const auto& arg : args) {
        argumentTypes.push_back(NYql::NCommon::ConvertMiniKQLType(
            exprContext.GetPosition(lambda->Pos()), arg.GetStaticType(), exprContext));
    }
    Y_ENSURE(NYql::UpdateLambdaAllArgumentsTypes(lambda, argumentTypes, exprContext));

    NYql::TTypeAnnotationContext typeContext;
    typeContext.DeprecatedSQL = true;
    typeContext.TimeProvider = CreateDefaultTimeProvider();
    typeContext.RandomProvider = CreateDefaultRandomProvider();
    typeContext.UdfResolver = NYql::NCommon::CreateSimpleUdfResolver(&functionRegistry);
    typeContext.ArrowResolver = NYql::MakeSimpleArrowResolver(functionRegistry);
    auto callableTransformer = NYql::CreateExtCallableTypeAnnotationTransformer(typeContext);
    auto typeTransformer = NYql::CreateTypeAnnotationTransformer(
        callableTransformer, typeContext);
    const auto status = NYql::InstantTransform(*typeTransformer, lambda, exprContext);
    Y_ENSURE(status.Level == NYql::IGraphTransformer::TStatus::Ok,
        "Cannot type annotate " << name << " lambda: "
            << exprContext.IssueManager.GetIssues().ToString());
}

TRuntimeNode::TList BuildAstWideLambda(
    NYql::TExprNode::TPtr& lambda,
    const TRuntimeNode::TList& args,
    TStringBuf name,
    TProgramBuilder& pb,
    IFunctionRegistry& functionRegistry,
    NYql::TExprContext& exprContext)
{
    PrepareAstLambda(lambda, args, name, functionRegistry, exprContext);

    NYql::NCommon::TMkqlCommonCallableCompiler compiler;
    NYql::NCommon::TMkqlBuildContext buildContext(compiler, pb, exprContext);
    return NYql::NCommon::MkqlBuildWideLambda(*lambda, buildContext, args);
}

TRuntimeNode BuildAstStreamLambda(
    NYql::TExprNode::TPtr& lambda,
    TRuntimeNode stream,
    TStringBuf name,
    TProgramBuilder& pb,
    IFunctionRegistry& functionRegistry,
    NYql::TExprContext& exprContext)
{
    const TRuntimeNode::TList args = {stream};
    PrepareAstLambda(lambda, args, name, functionRegistry, exprContext);

    NYql::NCommon::TMkqlCommonCallableCompiler compiler;
    NYql::NCommon::TMkqlBuildContext buildContext(compiler, pb, exprContext);
    auto result = NYql::NCommon::MkqlBuildLambda(*lambda, buildContext, args);
    Y_ENSURE(result.GetStaticType()->IsStream(),
        "Input transform must produce a stream, got " << *result.GetStaticType());
    return result;
}

EDataSlot GetDataSlot(TType* type)
{
    while (type->IsOptional()) {
        type = static_cast<TOptionalType*>(type)->GetItemType();
    }
    Y_ENSURE(type->IsData(), "Expected a DataSlot, got " << *type);
    const auto slot = static_cast<TDataType*>(type)->GetDataSlot();
    Y_ENSURE(slot, "Unknown data type: " << *type);
    return *slot;
}

void SaveOutputSlots(TAggregationAst& aggregationAst, const TRuntimeNode::TList& output)
{
    std::vector<EDataSlot> slots;
    slots.reserve(output.size());
    for (const auto& node : output) {
        slots.push_back(GetDataSlot(node.GetStaticType()));
    }
    Y_ENSURE(aggregationAst.KeyWidth <= slots.size(),
        "Aggregation AST key width " << aggregationAst.KeyWidth
            << " exceeds output width " << slots.size());
    if (aggregationAst.OutputSlots.empty()) {
        aggregationAst.OutputSlots = std::move(slots);
    } else {
        Y_ENSURE(aggregationAst.OutputSlots == slots,
            "Custom aggregation output types differ between graph implementations");
    }
}

void EnsureArrowStatus(const arrow::Status& status, TStringBuf operation)
{
    Y_ENSURE(status.ok(), operation << ": " << status.ToString());
}

EDataSlot ArrowTypeToDataSlot(const std::shared_ptr<arrow::DataType>& type)
{
    switch (type->id()) {
        case arrow::Type::BOOL: return EDataSlot::Bool;
        case arrow::Type::INT8: return EDataSlot::Int8;
        case arrow::Type::UINT8: return EDataSlot::Uint8;
        case arrow::Type::INT16: return EDataSlot::Int16;
        case arrow::Type::UINT16: return EDataSlot::Uint16;
        case arrow::Type::INT32: return EDataSlot::Int32;
        case arrow::Type::UINT32: return EDataSlot::Uint32;
        case arrow::Type::INT64: return EDataSlot::Int64;
        case arrow::Type::UINT64: return EDataSlot::Uint64;
        case arrow::Type::FLOAT: return EDataSlot::Float;
        case arrow::Type::DOUBLE: return EDataSlot::Double;
        case arrow::Type::STRING: return EDataSlot::Utf8;
        case arrow::Type::BINARY: return EDataSlot::String;
        case arrow::Type::DATE32: return EDataSlot::Date32;
        case arrow::Type::DATE64: return EDataSlot::Datetime64;
        case arrow::Type::TIMESTAMP: return EDataSlot::Timestamp64;
        default:
            ythrow yexception() << "Unsupported Parquet/Arrow type: " << type->ToString();
    }
}

std::shared_ptr<arrow::DataType> DataSlotArrowType(EDataSlot slot)
{
    switch (slot) {
        case EDataSlot::Bool:
        case EDataSlot::Uint8: return arrow::uint8();
        case EDataSlot::Int8: return arrow::int8();
        case EDataSlot::Int16: return arrow::int16();
        case EDataSlot::Uint16: return arrow::uint16();
        case EDataSlot::Int32:
        case EDataSlot::Date32: return arrow::int32();
        case EDataSlot::Uint32: return arrow::uint32();
        case EDataSlot::Int64:
        case EDataSlot::Datetime64:
        case EDataSlot::Timestamp64: return arrow::int64();
        case EDataSlot::Uint64: return arrow::uint64();
        case EDataSlot::Float: return arrow::float32();
        case EDataSlot::Double: return arrow::float64();
        case EDataSlot::Utf8: return arrow::utf8();
        case EDataSlot::String: return arrow::binary();
        default:
            ythrow yexception() << "No Arrow representation for data slot "
                                << NUdf::GetDataTypeInfo(slot).Name;
    }
}

std::shared_ptr<arrow::Array> CanonicalizeArray(
    const std::shared_ptr<arrow::Array>& array,
    EDataSlot slot)
{
    const auto targetType = DataSlotArrowType(slot);
    if (array->type()->Equals(targetType)) {
        return array;
    }

    auto cast = arrow::compute::Cast(*array, targetType);
    Y_ENSURE(cast.ok(), "Cannot convert Arrow column from " << array->type()->ToString()
        << " to the MKQL block representation " << targetType->ToString() << ": "
        << cast.status().ToString());
    return cast.ValueOrDie();
}

TDqBlockData ReadDqBlockDataFromParquet(const TRunParams& params)
{
    auto fileResult = arrow::io::ReadableFile::Open(params.DqBlockFile);
    Y_ENSURE(fileResult.ok(), "Cannot open Parquet file " << params.DqBlockFile << ": "
        << fileResult.status().ToString());
    auto file = fileResult.ValueOrDie();

    std::unique_ptr<parquet::arrow::FileReader> fileReader;
    EnsureArrowStatus(
        parquet::arrow::OpenFile(file, arrow::default_memory_pool(), &fileReader),
        "Cannot create Parquet reader");

    std::shared_ptr<arrow::Schema> schema;
    EnsureArrowStatus(fileReader->GetSchema(&schema), "Cannot read Parquet schema");

    TDqBlockData data;
    std::vector<int> columnIndices;
    std::unordered_set<std::string> seenColumns;
    for (const auto& name : params.DqBlockColumns) {
        Y_ENSURE(!name.empty(), "Empty name in --dq-block-columns");
        Y_ENSURE(seenColumns.emplace(name).second,
            "Duplicate column in --dq-block-columns: " << name);
        const int index = schema->GetFieldIndex(name);
        Y_ENSURE(index >= 0, "Column not found in Parquet schema: " << name);
        const auto& field = schema->field(index);
        data.Columns.push_back({name, ArrowTypeToDataSlot(field->type()), field->nullable()});
        columnIndices.push_back(index);
    }

    std::vector<int> rowGroups(fileReader->num_row_groups());
    std::iota(rowGroups.begin(), rowGroups.end(), 0);
    fileReader->set_batch_size(params.BlockSize);

    std::unique_ptr<arrow::RecordBatchReader> batchReader;
    EnsureArrowStatus(
        fileReader->GetRecordBatchReader(rowGroups, columnIndices, &batchReader),
        "Cannot create Parquet record batch reader");

    while (!params.RowsPerRun || data.Rows < params.RowsPerRun) {
        std::shared_ptr<arrow::RecordBatch> batch;
        EnsureArrowStatus(batchReader->ReadNext(&batch), "Cannot read Parquet record batch");
        if (!batch) {
            break;
        }

        size_t rows = batch->num_rows();
        if (params.RowsPerRun) {
            rows = std::min(rows, params.RowsPerRun - data.Rows);
        }
        if (!rows) {
            break;
        }

        TDqBlockBatch savedBatch;
        savedBatch.Rows = rows;
        savedBatch.Columns.reserve(data.Columns.size());
        Y_ENSURE(static_cast<size_t>(batch->num_columns()) == data.Columns.size(),
            "Parquet reader returned an unexpected number of columns");
        for (size_t column = 0; column < data.Columns.size(); ++column) {
            auto array = batch->column(column);
            if (rows != static_cast<size_t>(array->length())) {
                array = array->Slice(0, rows);
            }
            savedBatch.Columns.push_back(CanonicalizeArray(array, data.Columns[column].Slot));
        }
        data.Batches.push_back(std::move(savedBatch));
        data.Rows += rows;
    }

    Y_ENSURE(data.Rows > 0, "The selected Parquet input is empty");
    Cerr << "Preloaded " << data.Rows << " rows in " << data.Batches.size()
         << " Arrow blocks from " << params.DqBlockFile << Endl;
    for (const auto& column : data.Columns) {
        Cerr << "  " << column.Name << ": " << NUdf::GetDataTypeInfo(column.Slot).Name
             << (column.Optional ? "?" : "") << Endl;
    }
    return data;
}

TDqBlockData GenerateShuffledUint32Data(const TRunParams& params)
{
    constexpr ui64 uint32Cardinality = static_cast<ui64>(std::numeric_limits<ui32>::max()) + 1;
    Y_ENSURE(params.NumKeys <= uint32Cardinality,
        "Shuffle generator key count exceeds the Uint32 cardinality: " << params.NumKeys);

    std::vector<ui32> numbers(params.RowsPerRun);
    for (size_t i = 0; i < numbers.size(); ++i) {
        numbers[i] = static_cast<ui32>(i % params.NumKeys);
    }
    const ui64 seed = params.RandomSeed.value_or(0);
    std::mt19937_64 random(seed);
    std::shuffle(numbers.begin(), numbers.end(), random);

    constexpr size_t maxBlockRows = 10'000;
    const size_t blockRows = std::min(params.BlockSize, maxBlockRows);
    TDqBlockData data;
    data.Columns.push_back({"i", EDataSlot::Uint32, false});
    data.Batches.reserve((numbers.size() + blockRows - 1) / blockRows);
    for (size_t offset = 0; offset < numbers.size(); offset += blockRows) {
        const size_t rows = std::min(blockRows, numbers.size() - offset);
        arrow::UInt32Builder builder;
        EnsureArrowStatus(
            builder.AppendValues(numbers.data() + offset, rows),
            "Cannot build shuffle generator block");
        auto array = builder.Finish();
        Y_ENSURE(array.ok(),
            "Cannot finish shuffle generator block: " << array.status().ToString());
        TDqBlockBatch batch;
        batch.Columns.push_back(array.ValueOrDie());
        batch.Rows = rows;
        data.Batches.push_back(std::move(batch));
    }
    data.Rows = numbers.size();
    Cerr << "Generated " << data.Rows << " shuffled Uint32 rows with " << params.NumKeys
         << " distinct keys in " << data.Batches.size() << " Arrow blocks with seed " << seed << Endl;
    return data;
}

bool IsSummable(EDataSlot slot)
{
    switch (slot) {
        case EDataSlot::Int8:
        case EDataSlot::Uint8:
        case EDataSlot::Int16:
        case EDataSlot::Uint16:
        case EDataSlot::Int32:
        case EDataSlot::Uint32:
        case EDataSlot::Int64:
        case EDataSlot::Uint64:
        case EDataSlot::Float:
        case EDataSlot::Double:
            return true;
        default:
            return false;
    }
}

EDataSlot GetBlockSumResultSlot(EDataSlot slot)
{
    switch (slot) {
        case EDataSlot::Int8:
        case EDataSlot::Int16:
        case EDataSlot::Int32:
            return EDataSlot::Int64;
        case EDataSlot::Uint8:
        case EDataSlot::Uint16:
        case EDataSlot::Uint32:
            return EDataSlot::Uint64;
        default:
            return slot;
    }
}

std::vector<std::string> MakeAggregationColumnNames(
    const TDqBlockData& data,
    size_t width,
    bool postTransform)
{
    std::vector<std::string> result;
    result.reserve(width);
    if (postTransform) {
        for (size_t i = 0; i < width; ++i) {
            result.push_back(ToString(i + 1));
        }
    } else {
        Y_ENSURE(width == data.Columns.size(), "Unexpected aggregation input width");
        for (const auto& column : data.Columns) {
            result.push_back(column.Name);
        }
    }
    return result;
}

std::vector<size_t> ResolveKeys(
    const TRunParams& params,
    const std::vector<std::string>& columnNames)
{
    Y_ENSURE(!params.DqBlockKeyColumns.empty(), "At least one --dq-block-keys column is required");
    std::vector<size_t> result;
    std::unordered_set<std::string> seen;
    for (const auto& name : params.DqBlockKeyColumns) {
        Y_ENSURE(seen.emplace(name).second, "Duplicate key column: " << name);
        auto it = std::find(columnNames.begin(), columnNames.end(), name);
        Y_ENSURE(it != columnNames.end(), "Aggregation input has no key column named " << name);
        result.push_back(std::distance(columnNames.begin(), it));
    }
    return result;
}

std::vector<TAggregation> ResolveAggregations(
    const TRunParams& params,
    const std::vector<std::string>& columnNames)
{
    Y_ENSURE(!params.DqBlockAggregations.empty(), "At least one aggregation is required");
    std::vector<TAggregation> result;
    for (const auto& text : params.DqBlockAggregations) {
        const auto colon = text.find(':');
        const auto name = text.substr(0, colon);
        TAggregation aggregation;
        aggregation.NewRbo = name.find("-newrbo") != std::string::npos;
        aggregation.Kind = name.starts_with("sum") ? EAggregationKind::Sum :
            name.starts_with("avg") ? EAggregationKind::Avg : EAggregationKind::Count;
        Y_ENSURE(name == "sum" || name == "count" || name == "sum-newrbo" || name == "count-newrbo" ||
            name == "sum-newrbo-just" || name == "sum-newrbo-unwrap" || name == "count-newrbo-just" ||
            name == "avg-newrbo" || name == "avg-newrbo-just" || name == "avg-newrbo-unwrap",
            "Unsupported aggregation: " << text);
        Y_ENSURE(!aggregation.NewRbo || params.DqBlockImpl == "DqHashAggregate", "NewRBO forms require DqHashAggregate");
        if (name.ends_with("-just")) {
            aggregation.Finalizer = "just";
        }
        if (name.ends_with("-unwrap")) {
            aggregation.Finalizer = "unwrap";
        }
        if (colon != std::string::npos) {
            const auto column = text.substr(colon + 1);
            auto it = std::find(columnNames.begin(), columnNames.end(), column);
            Y_ENSURE(it != columnNames.end(), "Aggregation input has no column named " << column);
            aggregation.Column = std::distance(columnNames.begin(), it);
            aggregation.CountColumn = aggregation.Kind == EAggregationKind::Count;
            Y_ENSURE(!aggregation.CountColumn || aggregation.NewRbo, "Legacy count takes no column");
        } else {
            Y_ENSURE(aggregation.Kind == EAggregationKind::Count, "Sum and AVG require a column");
        }
        result.push_back(aggregation);
    }
    return result;
}

TRuntimeNode BuildAvgInit(TDqProgramBuilder& pb, TRuntimeNode input) {
    const auto pair = [&](TRuntimeNode value) {
        return pb.NewTuple({pb.Convert(value, pb.NewDataType(EDataSlot::Double)), pb.NewDataLiteral<ui64>(1)});
    };
    if (!input.GetStaticType()->IsOptional()) {
        return pair(input);
    }
    auto* type = pb.NewOptionalType(pb.NewTupleType({pb.NewDataType(EDataSlot::Double), pb.NewDataType(EDataSlot::Uint64)}));
    return pb.IfPresent({input}, [&](TRuntimeNode::TList args) {
        return pb.NewOptional(pair(args[0]));
    }, pb.NewEmptyOptional(type));
}

TRuntimeNode BuildAvgUpdate(TDqProgramBuilder& pb, TRuntimeNode input, TRuntimeNode state) {
    const auto pair = [&](TRuntimeNode value, TRuntimeNode previous) {
        return pb.NewTuple({pb.AggrAdd(pb.Nth(previous, 0), pb.Convert(value, pb.NewDataType(EDataSlot::Double))),
            pb.Increment(pb.Nth(previous, 1))});
    };
    if (!state.GetStaticType()->IsOptional()) {
        return pair(input, state);
    }
    return pb.IfPresent({state}, [&](TRuntimeNode::TList args) {
        const auto previous = args[0];
        return pb.IfPresent({input}, [&](TRuntimeNode::TList args) {
            return pb.NewOptional(pair(args[0], previous));
        }, pb.NewOptional(previous));
    }, BuildAvgInit(pb, input));
}

TRuntimeNode BuildAvgFinish(TDqProgramBuilder& pb, TRuntimeNode state) {
    const auto divide = [&](TRuntimeNode pair) {
        return pb.Div(pb.Nth(pair, 0), pb.Nth(pair, 1));
    };
    if (!state.GetStaticType()->IsOptional()) {
        return divide(state);
    }
    return pb.IfPresent({state}, [&](TRuntimeNode::TList args) {
        return pb.NewOptional(divide(args[0]));
    }, pb.NewEmptyOptional(pb.NewOptionalType(pb.NewDataType(EDataSlot::Double))));
}

class TPrebuiltBlockStream final : public NUdf::TBoxedValue {
public:
    TPrebuiltBlockStream(std::vector<std::vector<TUnboxedValue>> values, size_t iterations)
        : Values_(std::move(values))
        , Iterations_(iterations)
    {
    }

    NUdf::EFetchStatus Fetch(TUnboxedValue&) final
    {
        ythrow yexception() << "Only WideFetch is supported";
    }

    NUdf::EFetchStatus WideFetch(TUnboxedValue* result, ui32 width) final
    {
        if (Iteration_ == Iterations_) {
            return NUdf::EFetchStatus::Finish;
        }
        Y_ENSURE(width == Values_[Batch_].size(), "Unexpected block stream width");
        std::copy(Values_[Batch_].begin(), Values_[Batch_].end(), result);
        if (++Batch_ == Values_.size()) {
            Batch_ = 0;
            ++Iteration_;
        }
        return NUdf::EFetchStatus::Ok;
    }

private:
    std::vector<std::vector<TUnboxedValue>> Values_;
    const size_t Iterations_;
    size_t Batch_ = 0;
    size_t Iteration_ = 0;
};

TUnboxedValuePod ArrowValueToUnboxed(
    const std::shared_ptr<arrow::Array>& array,
    size_t row,
    EDataSlot slot)
{
    if (array->IsNull(row)) {
        return {};
    }

#define DQ_BLOCK_NUMERIC_VALUE(dataSlot, arrowArray, cppType) \
    case EDataSlot::dataSlot: \
        return TUnboxedValuePod(static_cast<cppType>( \
            std::static_pointer_cast<arrow::arrowArray>(array)->Value(row)))

    switch (slot) {
        DQ_BLOCK_NUMERIC_VALUE(Bool, UInt8Array, bool);
        DQ_BLOCK_NUMERIC_VALUE(Int8, Int8Array, i8);
        DQ_BLOCK_NUMERIC_VALUE(Uint8, UInt8Array, ui8);
        DQ_BLOCK_NUMERIC_VALUE(Int16, Int16Array, i16);
        DQ_BLOCK_NUMERIC_VALUE(Uint16, UInt16Array, ui16);
        DQ_BLOCK_NUMERIC_VALUE(Int32, Int32Array, i32);
        DQ_BLOCK_NUMERIC_VALUE(Uint32, UInt32Array, ui32);
        DQ_BLOCK_NUMERIC_VALUE(Int64, Int64Array, i64);
        DQ_BLOCK_NUMERIC_VALUE(Uint64, UInt64Array, ui64);
        DQ_BLOCK_NUMERIC_VALUE(Float, FloatArray, float);
        DQ_BLOCK_NUMERIC_VALUE(Double, DoubleArray, double);
        DQ_BLOCK_NUMERIC_VALUE(Date32, Int32Array, i32);
        DQ_BLOCK_NUMERIC_VALUE(Datetime64, Int64Array, i64);
        DQ_BLOCK_NUMERIC_VALUE(Timestamp64, Int64Array, i64);
        case EDataSlot::Utf8: {
            const auto value = std::static_pointer_cast<arrow::StringArray>(array)->GetView(row);
            if (value.empty()) {
                return TUnboxedValuePod::Embedded(0);
            }
            return TUnboxedValuePod(NUdf::TStringValue(NUdf::TStringRef(value.data(), value.size())));
        }
        case EDataSlot::String: {
            const auto value = std::static_pointer_cast<arrow::BinaryArray>(array)->GetView(row);
            if (value.empty()) {
                return TUnboxedValuePod::Embedded(0);
            }
            return TUnboxedValuePod(NUdf::TStringValue(NUdf::TStringRef(value.data(), value.size())));
        }
        default:
            ythrow yexception() << "Cannot scalarize data slot " << NUdf::GetDataTypeInfo(slot).Name;
    }

#undef DQ_BLOCK_NUMERIC_VALUE
}

class TScalarBlockStream final : public NUdf::TBoxedValue {
public:
    TScalarBlockStream(
        const std::vector<std::vector<TUnboxedValue>>& blocks,
        const std::vector<TType*>& itemTypes,
        const TComputationContext& context,
        size_t iterations)
        : Blocks_(blocks)
        , ItemTypes_(itemTypes)
        , Context_(context)
        , Iterations_(iterations)
    {
        TTypeInfoHelper typeInfoHelper;
        Readers_.reserve(ItemTypes_.size());
        Converters_.reserve(ItemTypes_.size());
        for (const auto* type : ItemTypes_) {
            Readers_.push_back(NUdf::MakeBlockReader(typeInfoHelper, type));
            Converters_.push_back(MakeBlockItemConverter(
                typeInfoHelper, type, Context_.Builder->GetPgBuilder()));
        }
    }

    NUdf::EFetchStatus Fetch(TUnboxedValue&) final
    {
        ythrow yexception() << "Only WideFetch is supported";
    }

    NUdf::EFetchStatus WideFetch(TUnboxedValue* result, ui32 width) final
    {
        if (Iteration_ == Iterations_) {
            return NUdf::EFetchStatus::Finish;
        }
        Y_ENSURE(width == ItemTypes_.size(), "Unexpected scalar stream width");
        const auto& batch = Blocks_[Batch_];
        Y_ENSURE(batch.size() == ItemTypes_.size() + 1, "Unexpected block stream width");
        for (size_t column = 0; column < ItemTypes_.size(); ++column) {
            const auto& datum = TArrowBlock::From(batch[column]).GetDatum();
            const auto item = datum.is_scalar()
                ? Readers_[column]->GetScalarItem(*datum.scalar())
                : Readers_[column]->GetItem(*datum.array(), Row_);
            result[column] = Converters_[column]->MakeValue(item, Context_.HolderFactory);
        }
        const size_t rows = TArrowBlock::From(batch.back()).GetDatum()
            .scalar_as<arrow::UInt64Scalar>().value;
        if (++Row_ == rows) {
            Row_ = 0;
            if (++Batch_ == Blocks_.size()) {
                Batch_ = 0;
                ++Iteration_;
            }
        }
        return NUdf::EFetchStatus::Ok;
    }

private:
    const std::vector<std::vector<TUnboxedValue>>& Blocks_;
    const std::vector<TType*>& ItemTypes_;
    const TComputationContext& Context_;
    std::vector<std::unique_ptr<NUdf::IBlockReader>> Readers_;
    std::vector<std::unique_ptr<IBlockItemConverter>> Converters_;
    const size_t Iterations_;
    size_t Batch_ = 0;
    size_t Row_ = 0;
    size_t Iteration_ = 0;
};

std::vector<TType*> MakeRawInputItemTypes(TProgramBuilder& pb, const TDqBlockData& data)
{
    std::vector<TType*> result;
    result.reserve(data.Columns.size());
    for (const auto& column : data.Columns) {
        result.push_back(pb.NewDataType(column.Slot, column.Optional));
    }
    return result;
}

std::vector<TType*> MakeBlockTypes(
    TProgramBuilder& pb,
    const std::vector<TType*>& itemTypes)
{
    std::vector<TType*> result;
    result.reserve(itemTypes.size());
    for (auto* type : itemTypes) {
        result.push_back(pb.NewBlockType(type, TBlockType::EShape::Many));
    }
    return result;
}

std::vector<TType*> ExtractTransformBlockTypes(TRuntimeNode output)
{
    Y_ENSURE(output.GetStaticType()->IsStream(),
        "Input transform must produce a stream, got " << *output.GetStaticType());
    auto* streamType = static_cast<TStreamType*>(output.GetStaticType());
    Y_ENSURE(streamType->GetItemType()->IsMulti(),
        "Input transform must produce a wide stream, got " << *output.GetStaticType());
    auto* multiType = static_cast<TMultiType*>(streamType->GetItemType());
    Y_ENSURE(multiType->GetElementsCount() >= 2,
        "Input transform must produce at least one block column and a block height");

    auto* heightType = multiType->GetElementType(multiType->GetElementsCount() - 1);
    Y_ENSURE(heightType->IsBlock(),
        "Input transform block height must be a BlockType, got " << *heightType);
    auto* heightBlockType = static_cast<TBlockType*>(heightType);
    Y_ENSURE(heightBlockType->GetShape() == TBlockType::EShape::Scalar &&
        heightBlockType->GetItemType()->IsData() &&
        static_cast<TDataType*>(heightBlockType->GetItemType())->GetDataSlot() == EDataSlot::Uint64,
        "Input transform must end with a scalar Uint64 block height, got " << *heightType);

    std::vector<TType*> result;
    result.reserve(multiType->GetElementsCount() - 1);
    for (ui32 i = 0; i + 1 < multiType->GetElementsCount(); ++i) {
        auto* type = multiType->GetElementType(i);
        Y_ENSURE(type->IsBlock(),
            "Input transform outputs must be BlockTypes, got " << *type);
        result.push_back(type);
    }
    return result;
}

std::vector<TType*> ExtractBlockItemTypes(const std::vector<TType*>& blockTypes)
{
    std::vector<TType*> result;
    result.reserve(blockTypes.size());
    for (auto* type : blockTypes) {
        Y_ENSURE(type->IsBlock(), "Expected a BlockType, got " << *type);
        result.push_back(static_cast<TBlockType*>(type)->GetItemType());
    }
    return result;
}

EDataSlot GetBlockItemDataSlot(TType* type)
{
    Y_ENSURE(type->IsBlock(), "Expected a BlockType, got " << *type);
    return GetDataSlot(static_cast<TBlockType*>(type)->GetItemType());
}

template<bool LLVM, bool Spilling>
std::vector<TType*> MakeAggregationInputBlockTypes(
    TKqpSetup<LLVM, Spilling>& setup,
    const TDqBlockData& data,
    TInputTransformAst* inputTransformAst)
{
    auto& pb = setup.GetKqpBuilder();
    auto result = MakeBlockTypes(pb, MakeRawInputItemTypes(pb, data));
    if (!inputTransformAst || !inputTransformAst->InputTransform) {
        return result;
    }

    result.push_back(pb.NewBlockType(
        pb.NewDataType(EDataSlot::Uint64), TBlockType::EShape::Scalar));
    auto* streamType = pb.NewStreamType(pb.NewMultiType(result));
    return ExtractTransformBlockTypes(BuildAstStreamLambda(
        inputTransformAst->InputTransform, pb.Arg(streamType), "input transform", pb,
        *setup.FunctionRegistry, inputTransformAst->ExprContext));
}

THolder<IComputationGraph> BuildInputTransformGraph(
    TKqpSetup<false, false>& setup,
    const TDqBlockData& data,
    TInputTransformAst& inputTransformAst,
    std::vector<TType*>& outputBlockTypes)
{
    auto& pb = setup.GetKqpBuilder();
    auto inputTypes = MakeBlockTypes(pb, MakeRawInputItemTypes(pb, data));
    inputTypes.push_back(pb.NewBlockType(
        pb.NewDataType(EDataSlot::Uint64), TBlockType::EShape::Scalar));
    auto* streamType = pb.NewStreamType(pb.NewMultiType(inputTypes));
    auto streamCallable = TCallableBuilder(pb.GetTypeEnvironment(), "TestList", streamType).Build();
    const auto input = TRuntimeNode(streamCallable, false);
    auto output = BuildAstStreamLambda(
        inputTransformAst.InputTransform, input, "input transform", pb,
        *setup.FunctionRegistry, inputTransformAst.ExprContext);
    outputBlockTypes = ExtractTransformBlockTypes(output);
    return setup.BuildGraph(output, {streamCallable});
}

template<bool LLVM, bool Spilling>
THolder<IComputationGraph> BuildBlockCombineHashedGraph(
    TKqpSetup<LLVM, Spilling>& setup,
    const std::vector<TType*>& inputBlockTypes,
    const std::vector<size_t>& keys,
    const std::vector<TAggregation>& aggregations)
{
    auto& pb = setup.GetKqpBuilder();
    auto inputTypes = inputBlockTypes;
    inputTypes.push_back(pb.NewBlockType(
        pb.NewDataType(EDataSlot::Uint64), TBlockType::EShape::Scalar));
    auto* streamType = pb.NewStreamType(pb.NewMultiType(inputTypes));
    auto streamCallable = TCallableBuilder(pb.GetTypeEnvironment(), "TestList", streamType).Build();

    std::vector<ui32> blockKeys;
    std::vector<TType*> outputTypes;
    blockKeys.reserve(keys.size());
    outputTypes.reserve(keys.size() + aggregations.size() + 1);
    for (size_t key : keys) {
        Y_ENSURE(key < inputBlockTypes.size(), "Key column index exceeds input transform output width");
        Y_ENSURE(key <= std::numeric_limits<ui32>::max(), "Key column index exceeds Uint32");
        blockKeys.push_back(static_cast<ui32>(key));
        auto* itemType = static_cast<TBlockType*>(inputBlockTypes[key])->GetItemType();
        outputTypes.push_back(pb.NewBlockType(itemType, TBlockType::EShape::Many));
    }

    std::vector<TAggInfo> blockAggregations;
    blockAggregations.reserve(aggregations.size());
    for (const auto& aggregation : aggregations) {
        if (aggregation.Kind == EAggregationKind::Sum) {
            Y_ENSURE(aggregation.Column < inputBlockTypes.size(),
                "Sum column index exceeds input transform output width");
            Y_ENSURE(aggregation.Column <= std::numeric_limits<ui32>::max(),
                "Sum column index exceeds Uint32");
            blockAggregations.push_back({
                .Name = "sum",
                .ArgsColumns = {static_cast<ui32>(aggregation.Column)},
            });
            const auto inputSlot = GetBlockItemDataSlot(inputBlockTypes[aggregation.Column]);
            Y_ENSURE(IsSummable(inputSlot), "Cannot sum aggregation input column "
                << aggregation.Column << " of type " << NUdf::GetDataTypeInfo(inputSlot).Name);
            auto* itemType = pb.NewOptionalType(pb.NewDataType(
                GetBlockSumResultSlot(inputSlot)));
            outputTypes.push_back(pb.NewBlockType(itemType, TBlockType::EShape::Many));
        } else {
            blockAggregations.push_back({.Name = "count_all", .ArgsColumns = {}});
            outputTypes.push_back(pb.NewBlockType(
                pb.NewDataType(EDataSlot::Uint64), TBlockType::EShape::Many));
        }
    }
    outputTypes.push_back(inputTypes.back());
    auto* outputType = pb.NewStreamType(pb.NewMultiType(outputTypes));
    auto output = pb.BlockCombineHashed(
        TRuntimeNode(streamCallable, false), {}, blockKeys, blockAggregations, outputType);
    return setup.BuildGraph(output, {streamCallable});
}

template<bool LLVM, bool Spilling>
THolder<IComputationGraph> BuildGraph(
    TKqpSetup<LLVM, Spilling>& setup,
    const std::vector<TType*>& inputBlockTypes,
    const std::vector<size_t>& keys,
    const std::vector<TAggregation>& aggregations,
    bool blocks,
    bool dqAggregate,
    TAggregationAst* aggregationAst = nullptr,
    bool promoteSums = false, ui32 nativeVersion = 0, bool stream = false)
{
    auto& pb = setup.GetKqpBuilder();
    auto inputTypes = blocks ? inputBlockTypes : ExtractBlockItemTypes(inputBlockTypes);
    if (blocks) {
        inputTypes.push_back(pb.NewBlockType(
            pb.NewDataType(EDataSlot::Uint64), TBlockType::EShape::Scalar));
    }

    auto* streamType = pb.NewStreamType(pb.NewMultiType(inputTypes));
    auto streamCallable = TCallableBuilder(pb.GetTypeEnvironment(), "TestList", streamType).Build();

    const auto input = stream ? TRuntimeNode(streamCallable, false) : pb.ToFlow(TRuntimeNode(streamCallable, false), {});
    if (aggregationAst) {
        auto buildLambda = [&](size_t index, const TRuntimeNode::TList& args, TStringBuf name) {
            return BuildAstWideLambda(
                aggregationAst->Lambdas[index], args, name, pb,
                *setup.FunctionRegistry, aggregationAst->ExprContext);
        };

        auto keyExtractor = [&](TRuntimeNode::TList items) {
            return buildLambda(0, items, "extractKey");
        };
        auto init = [&](TRuntimeNode::TList keyNodes, TRuntimeNode::TList items) {
            keyNodes.insert(keyNodes.end(), items.begin(), items.end());
            return buildLambda(1, keyNodes, "init");
        };
        auto update = [&](TRuntimeNode::TList keyNodes, TRuntimeNode::TList items, TRuntimeNode::TList state) {
            keyNodes.insert(keyNodes.end(), items.begin(), items.end());
            keyNodes.insert(keyNodes.end(), state.begin(), state.end());
            return buildLambda(2, keyNodes, "update");
        };
        auto finish = [&](TRuntimeNode::TList keyNodes, TRuntimeNode::TList state) {
            keyNodes.insert(keyNodes.end(), state.begin(), state.end());
            auto output = buildLambda(3, keyNodes, "finalize");
            SaveOutputSlots(*aggregationAst, output);
            return output;
        };

        TRuntimeNode output;
        if (dqAggregate) {
            output = pb.FromFlow(
                pb.DqHashAggregate(input, Spilling, keyExtractor, init, update, finish));
        } else {
            output = pb.FromFlow(
                pb.WideCombiner(input, 0, keyExtractor, init, update, finish));
        }
        return setup.BuildGraph(output, {streamCallable});
    }

    auto keyExtractor = [&](TRuntimeNode::TList items) {
        TRuntimeNode::TList result;
        result.reserve(keys.size());
        for (size_t column : keys) {
            result.push_back(items[column]);
        }
        return result;
    };
    auto promoteSum = [&](TRuntimeNode item, bool newRbo) {
        if (!promoteSums && !newRbo) {
            return item;
        }
        const auto inputSlot = GetDataSlot(item.GetStaticType());
        TType* resultType = pb.NewDataType(GetBlockSumResultSlot(inputSlot));
        if (item.GetStaticType()->IsOptional()) {
            resultType = pb.NewOptionalType(resultType);
        }
        return pb.Convert(item, resultType);
    };
    auto init = [&](TRuntimeNode::TList, TRuntimeNode::TList items) {
        TRuntimeNode::TList result;
        result.reserve(aggregations.size());
        for (const auto& aggregation : aggregations) {
            if (aggregation.Kind == EAggregationKind::Sum) {
                result.push_back(promoteSum(items[aggregation.Column], aggregation.NewRbo));
            } else if (aggregation.Kind == EAggregationKind::Avg) {
                result.push_back(BuildAvgInit(pb, items[aggregation.Column]));
            } else if (aggregation.CountColumn) {
                result.push_back(pb.AggrCountInit(items[aggregation.Column]));
            } else {
                result.push_back(pb.template NewDataLiteral<ui64>(1));
            }
        }
        return result;
    };
    auto update = [&](TRuntimeNode::TList, TRuntimeNode::TList items, TRuntimeNode::TList state) {
        TRuntimeNode::TList result;
        result.reserve(aggregations.size());
        for (size_t i = 0; i < aggregations.size(); ++i) {
            if (aggregations[i].Kind == EAggregationKind::Sum) {
                auto item = (promoteSums || aggregations[i].NewRbo)
                    ? pb.Convert(items[aggregations[i].Column], state[i].GetStaticType())
                    : items[aggregations[i].Column];
                result.push_back(pb.AggrAdd(item, state[i]));
            } else if (aggregations[i].Kind == EAggregationKind::Avg) {
                result.push_back(BuildAvgUpdate(pb, items[aggregations[i].Column], state[i]));
            } else if (aggregations[i].CountColumn) {
                result.push_back(pb.AggrCountUpdate(items[aggregations[i].Column], state[i]));
            } else if (aggregations[i].NewRbo) {
                result.push_back(pb.Increment(state[i]));
            } else {
                result.push_back(pb.AggrAdd(pb.template NewDataLiteral<ui64>(1), state[i]));
            }
        }
        return result;
    };
    auto finish = [&](TRuntimeNode::TList keyNodes, TRuntimeNode::TList state) {
        for (size_t i = 0; i < state.size(); ++i) {
            if (aggregations[i].Kind == EAggregationKind::Avg) {
                state[i] = BuildAvgFinish(pb, state[i]);
            }
            if (aggregations[i].Finalizer == "just") {
                Y_ENSURE(!state[i].GetStaticType()->IsOptional(), "Just requires nonoptional state");
                state[i] = pb.NewOptional(state[i]);
            } else if (aggregations[i].Finalizer == "unwrap") {
                Y_ENSURE(state[i].GetStaticType()->IsOptional(), "Unwrap requires optional state");
                state[i] = pb.Unwrap(state[i], pb.template NewDataLiteral<NUdf::EDataSlot::String>("native benchmark"), "native benchmark", 1, 1);
            }
            keyNodes.push_back(state[i]);
        }
        return keyNodes;
    };

    TDqNativeAggregationParams native;
    if (nativeVersion) {
        const auto scalarTypes = ExtractBlockItemTypes(inputBlockTypes);
        for (ui32 i = 0; i < aggregations.size(); ++i) {
            const auto& agg = aggregations[i];
            if (!agg.NewRbo) {
                continue;
            }
            const bool avg = agg.Kind == EAggregationKind::Avg;
            const bool present = agg.CountColumn && scalarTypes[agg.Column]->IsOptional();
            native.Descriptors.push_back({
                avg ? "avg" : agg.Kind == EAggregationKind::Sum ? "sum" : present ? "count_present" : "count_rows",
                avg ? (agg.Finalizer == "identity" ? TString("avg") : TString("avg_") + agg.Finalizer) : agg.Finalizer,
                agg.Kind != EAggregationKind::Count || present ? std::vector<ui32>{ui32(agg.Column)} : std::vector<ui32>{},
                {ui32(keys.size()) + i}, {i}});
        }
        Y_ENSURE(!native.Descriptors.empty(), "Native version requires at least one NewRBO aggregation");
        native.Version = nativeVersion;
    }
    if (dqAggregate) {
        Cerr << "DQ graph=" << (stream ? "Stream" : "Flow") << " native version=" << native.Version
            << " descriptors=" << native.Descriptors.size() << Endl;
        for (const auto& d : native.Descriptors) {
            Cerr << "Native pair " << d.Aggregation << '/' << d.Finalizer << Endl;
        }
    }
    TRuntimeNode output;
    if (dqAggregate) {
        output = pb.DqHashAggregate(input, Spilling, keyExtractor, init, update, finish, native);
        if (!stream) {
            output = pb.FromFlow(output);
        }
    } else {
        output = pb.FromFlow(pb.WideCombiner(input, 0, keyExtractor, init, update, finish));
    }
    return setup.BuildGraph(output, {streamCallable});
}

std::vector<std::vector<TUnboxedValue>> WrapBlockValues(
    const TDqBlockData& data,
    const TComputationContext& context)
{
    std::vector<std::vector<TUnboxedValue>> result;
    result.reserve(data.Batches.size());
    for (const auto& batch : data.Batches) {
        std::vector<TUnboxedValue> values;
        values.reserve(data.Columns.size() + 1);
        for (const auto& column : batch.Columns) {
            values.push_back(context.HolderFactory.CreateArrowBlock(
                arrow::Datum(column), context.RuntimeSettings.DatumValidation.Get()));
        }
        values.push_back(MakeBlockCount(
            context.HolderFactory, batch.Rows, context.RuntimeSettings.DatumValidation.Get()));
        result.push_back(std::move(values));
    }
    return result;
}

using TBlockDatums = std::vector<std::vector<arrow::Datum>>;

TBlockDatums CollectBlockDatums(
    IComputationGraph& graph,
    size_t width,
    size_t expectedRows)
{
    TBlockDatums result;
    std::vector<TUnboxedValue> values(width + 1);
    size_t rows = 0;
    const auto stream = graph.GetValue();
    NUdf::EFetchStatus status;
    while ((status = stream.WideFetch(values.data(), values.size())) !=
        NUdf::EFetchStatus::Finish) {
        if (status == NUdf::EFetchStatus::Yield) {
            continue;
        }
        rows += TArrowBlock::From(values.back()).GetDatum()
            .scalar_as<arrow::UInt64Scalar>().value;
        std::vector<arrow::Datum> datums;
        datums.reserve(values.size());
        for (const auto& value : values) {
            datums.push_back(TArrowBlock::From(value).GetDatum());
        }
        result.push_back(std::move(datums));
    }
    Y_ENSURE(rows == expectedRows, "Input transform changed the row count from "
        << expectedRows << " to " << rows);
    Y_ENSURE(!result.empty(), "Input transform produced no blocks");
    Cerr << "Precomputed " << rows << " transformed rows in " << result.size()
         << " Arrow blocks" << Endl;
    return result;
}

std::vector<std::vector<TUnboxedValue>> WrapBlockDatums(
    const TBlockDatums& blocks,
    const TComputationContext& context)
{
    std::vector<std::vector<TUnboxedValue>> result;
    result.reserve(blocks.size());
    for (const auto& block : blocks) {
        std::vector<TUnboxedValue> values;
        values.reserve(block.size());
        for (const auto& datum : block) {
            auto datumCopy = datum;
            values.push_back(context.HolderFactory.CreateArrowBlock(
                std::move(datumCopy), context.RuntimeSettings.DatumValidation.Get()));
        }
        result.push_back(std::move(values));
    }
    return result;
}

template<typename T>
void AppendPod(std::string& result, T value)
{
    result.append(reinterpret_cast<const char*>(&value), sizeof(value));
}

void AppendUnboxed(std::string& result, const TUnboxedValue& value, EDataSlot slot)
{
    if (!value) {
        result.push_back(0);
        return;
    }
    result.push_back(1);

#define DQ_BLOCK_APPEND_VALUE(dataSlot, cppType) \
    case EDataSlot::dataSlot: AppendPod(result, value.Get<cppType>()); return

    switch (slot) {
        DQ_BLOCK_APPEND_VALUE(Bool, bool);
        DQ_BLOCK_APPEND_VALUE(Int8, i8);
        DQ_BLOCK_APPEND_VALUE(Uint8, ui8);
        DQ_BLOCK_APPEND_VALUE(Int16, i16);
        DQ_BLOCK_APPEND_VALUE(Uint16, ui16);
        DQ_BLOCK_APPEND_VALUE(Int32, i32);
        DQ_BLOCK_APPEND_VALUE(Uint32, ui32);
        DQ_BLOCK_APPEND_VALUE(Int64, i64);
        DQ_BLOCK_APPEND_VALUE(Uint64, ui64);
        DQ_BLOCK_APPEND_VALUE(Float, float);
        DQ_BLOCK_APPEND_VALUE(Double, double);
        DQ_BLOCK_APPEND_VALUE(Date32, i32);
        DQ_BLOCK_APPEND_VALUE(Datetime64, i64);
        DQ_BLOCK_APPEND_VALUE(Timestamp64, i64);
        case EDataSlot::Utf8:
        case EDataSlot::String: {
            const auto string = value.AsStringRef();
            AppendPod(result, string.Size());
            result.append(string.Data(), string.Size());
            return;
        }
        default:
            ythrow yexception() << "Cannot encode data slot " << NUdf::GetDataTypeInfo(slot).Name;
    }

#undef DQ_BLOCK_APPEND_VALUE
}

using TResultMap = std::unordered_map<std::string, std::string>;

template<typename T>
T ReadPod(const char*& position)
{
    T result;
    std::memcpy(&result, position, sizeof(result));
    position += sizeof(result);
    return result;
}

template<typename T>
bool ValuesEqual(T left, T right)
{
    if constexpr (std::is_floating_point_v<T>) {
        if (std::isnan(left) || std::isnan(right)) {
            return std::isnan(left) && std::isnan(right);
        }
        const T scale = std::max<T>({1, std::abs(left), std::abs(right)});
        return std::abs(left - right) <= 100 * std::numeric_limits<T>::epsilon() * scale;
    } else {
        return left == right;
    }
}

template<typename T>
bool EncodedValueEqual(const char*& left, const char*& right)
{
    const bool hasLeft = *left++;
    const bool hasRight = *right++;
    if (hasLeft != hasRight) {
        return false;
    }
    if (!hasLeft) {
        return true;
    }
    return ValuesEqual(ReadPod<T>(left), ReadPod<T>(right));
}

bool EncodedAggregatesEqual(
    const std::string& leftValues,
    const std::string& rightValues,
    const std::vector<EDataSlot>& slots)
{
    const char* left = leftValues.data();
    const char* right = rightValues.data();
    for (EDataSlot slot : slots) {
        bool equal = false;
#define DQ_BLOCK_COMPARE_VALUE(dataSlot, cppType) \
        case EDataSlot::dataSlot: equal = EncodedValueEqual<cppType>(left, right); break

        switch (slot) {
            DQ_BLOCK_COMPARE_VALUE(Int8, i8);
            DQ_BLOCK_COMPARE_VALUE(Uint8, ui8);
            DQ_BLOCK_COMPARE_VALUE(Int16, i16);
            DQ_BLOCK_COMPARE_VALUE(Uint16, ui16);
            DQ_BLOCK_COMPARE_VALUE(Int32, i32);
            DQ_BLOCK_COMPARE_VALUE(Uint32, ui32);
            DQ_BLOCK_COMPARE_VALUE(Int64, i64);
            DQ_BLOCK_COMPARE_VALUE(Uint64, ui64);
            DQ_BLOCK_COMPARE_VALUE(Float, float);
            DQ_BLOCK_COMPARE_VALUE(Double, double);
            default:
                ythrow yexception() << "Cannot compare aggregate data slot "
                                    << NUdf::GetDataTypeInfo(slot).Name;
        }
#undef DQ_BLOCK_COMPARE_VALUE
        if (!equal) {
            return false;
        }
    }
    return left == leftValues.data() + leftValues.size() &&
           right == rightValues.data() + rightValues.size();
}

std::vector<EDataSlot> MakeOutputSlots(
    const std::vector<TType*>& inputBlockTypes,
    const std::vector<size_t>& keys,
    const std::vector<TAggregation>& aggregations,
    bool promoteSums)
{
    std::vector<EDataSlot> result;
    result.reserve(keys.size() + aggregations.size());
    for (size_t key : keys) {
        Y_ENSURE(key < inputBlockTypes.size(),
            "Key column index exceeds input transform output width");
        result.push_back(GetBlockItemDataSlot(inputBlockTypes[key]));
    }
    for (const auto& aggregation : aggregations) {
        if (aggregation.Kind == EAggregationKind::Count) {
            result.push_back(EDataSlot::Uint64);
            continue;
        }
        Y_ENSURE(aggregation.Column < inputBlockTypes.size(),
            "Aggregation column index exceeds input transform output width");
        const auto inputSlot = GetBlockItemDataSlot(inputBlockTypes[aggregation.Column]);
        Y_ENSURE(IsSummable(inputSlot), "Cannot sum or average aggregation input column "
            << aggregation.Column << " of type " << NUdf::GetDataTypeInfo(inputSlot).Name);
        if (aggregation.Kind == EAggregationKind::Avg) {
            result.push_back(EDataSlot::Double);
            continue;
        }
        if (aggregation.NewRbo) {
            Y_ENSURE(inputSlot == EDataSlot::Int8 || inputSlot == EDataSlot::Int16 || inputSlot == EDataSlot::Int32 || inputSlot == EDataSlot::Int64 ||
                inputSlot == EDataSlot::Uint8 || inputSlot == EDataSlot::Uint16 || inputSlot == EDataSlot::Uint32 || inputSlot == EDataSlot::Uint64,
                "NewRBO predefined sums require integer inputs");
        }
        result.push_back((promoteSums || aggregation.NewRbo) ? GetBlockSumResultSlot(inputSlot) : inputSlot);
    }
    return result;
}

TResultMap CollectScalarResults(
    const TUnboxedValue& stream,
    const std::vector<EDataSlot>& outputSlots,
    size_t keyWidth)
{
    TResultMap result;
    std::vector<TUnboxedValue> values(outputSlots.size());
    NUdf::EFetchStatus status;
    while ((status = stream.WideFetch(values.data(), values.size())) != NUdf::EFetchStatus::Finish) {
        if (status == NUdf::EFetchStatus::Yield) {
            continue;
        }
        std::string key;
        std::string aggregates;
        for (size_t i = 0; i < outputSlots.size(); ++i) {
            AppendUnboxed(i < keyWidth ? key : aggregates, values[i], outputSlots[i]);
        }
        Y_ENSURE(result.emplace(std::move(key), std::move(aggregates)).second,
            "Reference combiner produced a duplicate key");
    }
    return result;
}

TResultMap CollectBlockResults(
    const TUnboxedValue& stream,
    const std::vector<EDataSlot>& outputSlots,
    size_t keyWidth,
    TStringBuf implementation)
{
    TResultMap result;
    std::vector<TUnboxedValue> values(outputSlots.size() + 1);
    NUdf::EFetchStatus status;
    while ((status = stream.WideFetch(values.data(), values.size())) != NUdf::EFetchStatus::Finish) {
        if (status == NUdf::EFetchStatus::Yield) {
            continue;
        }
        const size_t rows = TArrowBlock::From(values.back()).GetDatum()
            .scalar_as<arrow::UInt64Scalar>().value;
        std::vector<std::shared_ptr<arrow::Array>> arrays;
        arrays.reserve(outputSlots.size());
        for (size_t i = 0; i < outputSlots.size(); ++i) {
            arrays.push_back(TArrowBlock::From(values[i]).GetDatum().make_array());
        }
        for (size_t row = 0; row < rows; ++row) {
            std::string key;
            std::string aggregates;
            for (size_t i = 0; i < outputSlots.size(); ++i) {
                const auto value = ArrowValueToUnboxed(arrays[i], row, outputSlots[i]);
                AppendUnboxed(i < keyWidth ? key : aggregates, value, outputSlots[i]);
            }
            Y_ENSURE(result.emplace(std::move(key), std::move(aggregates)).second,
                implementation << " produced a duplicate key");
        }
    }
    return result;
}

size_t CountBlockResults(const TUnboxedValue& stream, size_t outputWidth)
{
    std::vector<TUnboxedValue> values(outputWidth + 1);
    size_t rows = 0;
    NUdf::EFetchStatus status;
    while ((status = stream.WideFetch(values.data(), values.size())) != NUdf::EFetchStatus::Finish) {
        if (status == NUdf::EFetchStatus::Ok) {
            rows += TArrowBlock::From(values.back()).GetDatum()
                .scalar_as<arrow::UInt64Scalar>().value;
        }
    }
    return rows;
}

template<bool LLVM, bool Spilling>
TRunResult MeasureGraph(IComputationGraph& graph, size_t outputWidth)
{
    TPerfCounters counters;
    TRunResult result;
    auto& stats = result.Execution.emplace();
    const long maxRssBefore = GetMaxRSS();
    counters.Start();
    const auto start = GetThreadCPUTime();
    const size_t outputRows = CountBlockResults(graph.GetValue(), outputWidth);
    stats.ThreadTime = GetThreadCPUTimeDelta(start);
    counters.Stop(stats);
    result.MaxRSSDelta = GetMaxRSSDelta(maxRssBefore);
    Cerr << "Output row count: " << outputRows << Endl;
    return result;
}

template<bool LLVM, bool Spilling>
void Verify(
    IComputationGraph& blockGraph,
    const TDqBlockData& data,
    const std::vector<std::vector<TUnboxedValue>>& blockValues,
    const std::vector<size_t>& keys,
    const std::vector<TAggregation>& aggregations,
    const std::vector<EDataSlot>& outputSlots,
    TInputTransformAst* inputTransformAst,
    TAggregationAst* aggregationAst,
    size_t iterations,
    TStringBuf implementation,
    bool promoteSums)
{
    const size_t keyWidth = aggregationAst ? aggregationAst->KeyWidth : keys.size();
    Y_ENSURE(keyWidth <= outputSlots.size(), "Key width exceeds aggregation output width");
    const std::vector<EDataSlot> aggregateSlots(
        outputSlots.begin() + keyWidth, outputSlots.end());
    auto actual = CollectBlockResults(
        blockGraph.GetValue(), outputSlots, keyWidth, implementation);

    TKqpSetup<false, false> referenceSetup(GetPerfTestFactory());
    const auto referenceInputBlockTypes = MakeAggregationInputBlockTypes(
        referenceSetup, data, inputTransformAst);
    auto referenceGraph = BuildGraph(
        referenceSetup, referenceInputBlockTypes, keys, aggregations, false, false,
        aggregationAst, promoteSums);
    const auto referenceInputItemTypes = ExtractBlockItemTypes(referenceInputBlockTypes);
    auto scalarStream = TUnboxedValuePod(new TScalarBlockStream(
        blockValues, referenceInputItemTypes, referenceGraph->GetContext(), iterations));
    referenceGraph->GetEntryPoint(0, true)->SetValue(
        referenceGraph->GetContext(), std::move(scalarStream));
    auto expected = CollectScalarResults(referenceGraph->GetValue(), outputSlots, keyWidth);

    Y_ENSURE(actual.size() == expected.size(), "Verification failed: " << implementation
        << " produced " << actual.size() << " groups, reference produced " << expected.size());
    for (const auto& [key, value] : expected) {
        const auto it = actual.find(key);
        Y_ENSURE(it != actual.end(), "Verification failed: result is missing a key");
        Y_ENSURE(EncodedAggregatesEqual(it->second, value, aggregateSlots),
            "Verification failed: aggregate values differ for a key");
    }
    Cerr << "Verification passed for " << actual.size() << " groups" << Endl;
}

} // namespace

template<bool LLVM, bool Spilling>
void RunTestDqBlock(TRunParams params, TTestResultCollector& printout)
{
    NYql::NLog::InitLogger("cerr", false);

    auto data = params.DqBlockGenerator.empty()
        ? ReadDqBlockDataFromParquet(params)
        : GenerateShuffledUint32Data(params);
    auto aggregationAst = params.DqBlockAstFile.empty()
        ? THolder<TAggregationAst>()
        : LoadAggregationAst(params.DqBlockAstFile);
    auto generatorAst = params.DqBlockGeneratorAstFile.empty()
        ? THolder<TInputTransformAst>()
        : LoadInputTransformAst(params.DqBlockGeneratorAstFile);
    Y_ENSURE(!aggregationAst || !generatorAst,
        "Aggregation AST and input transform AST cannot be used together");
    TInputTransformAst* inputTransformAst = aggregationAst
        ? static_cast<TInputTransformAst*>(aggregationAst.Get())
        : generatorAst.Get();
    std::vector<size_t> keys;
    std::vector<TAggregation> aggregations;
    std::vector<EDataSlot> outputSlots;
    const bool blockCombineHashed = params.DqBlockImpl == "BlockCombineHashed";
    Y_ENSURE(blockCombineHashed || params.DqBlockImpl == "DqHashAggregate",
        "Unknown DQ block implementation: " << params.DqBlockImpl);
    Y_ENSURE(!blockCombineHashed || (!LLVM && !Spilling),
        "BlockCombineHashed does not support LLVM or spilling");
    Y_ENSURE(!blockCombineHashed || !aggregationAst,
        "BlockCombineHashed does not support custom aggregation lambdas");
    params.RowsPerRun = data.Rows;

    THolder<TKqpSetup<false, false>> transformSetup;
    THolder<IComputationGraph> transformGraph;
    std::vector<TType*> transformOutputBlockTypes;
    TBlockDatums transformedBlocks;
    THolder<TKqpSetup<LLVM, Spilling>> setup;
    std::vector<std::vector<TUnboxedValue>> blockValues;
    if (inputTransformAst && inputTransformAst->InputTransform) {
        transformSetup = MakeHolder<TKqpSetup<false, false>>(GetPerfTestFactory());
        transformGraph = BuildInputTransformGraph(
            *transformSetup, data, *inputTransformAst, transformOutputBlockTypes);
        auto inputStream = TUnboxedValuePod(new TPrebuiltBlockStream(
            WrapBlockValues(data, transformGraph->GetContext()), 1));
        transformGraph->GetEntryPoint(0, true)->SetValue(
            transformGraph->GetContext(), std::move(inputStream));
        transformedBlocks = CollectBlockDatums(
            *transformGraph, transformOutputBlockTypes.size(), data.Rows);
        transformGraph.Reset();
    }

    setup = MakeHolder<TKqpSetup<LLVM, Spilling>>(GetPerfTestFactory());
    setup->Alloc.Ref().ForcefullySetMemoryYellowZone(Spilling);
    const auto inputBlockTypes = MakeAggregationInputBlockTypes(*setup, data, inputTransformAst);
    if (!transformOutputBlockTypes.empty()) {
        Y_ENSURE(inputBlockTypes.size() == transformOutputBlockTypes.size(),
            "Input transform output width changed between graph builds");
        for (size_t i = 0; i < inputBlockTypes.size(); ++i) {
            const TString transformType = TStringBuilder() << *transformOutputBlockTypes[i];
            const TString inputType = TStringBuilder() << *inputBlockTypes[i];
            Y_ENSURE(inputType == transformType,
                "Input transform output type changed between graph builds: "
                    << transformType << " vs " << inputType);
        }
    }
    if (!aggregationAst) {
        const auto columnNames = MakeAggregationColumnNames(
            data, inputBlockTypes.size(), static_cast<bool>(generatorAst));
        if (generatorAst) {
            Cerr << "Post-transform columns:" << Endl;
            for (size_t i = 0; i < columnNames.size(); ++i) {
                Cerr << "  " << columnNames[i] << ": "
                    << *static_cast<TBlockType*>(inputBlockTypes[i])->GetItemType() << Endl;
            }
        }
        keys = ResolveKeys(params, columnNames);
        aggregations = ResolveAggregations(params, columnNames);
        outputSlots = MakeOutputSlots(
            inputBlockTypes, keys, aggregations, blockCombineHashed);
    }
    auto graph = blockCombineHashed
        ? BuildBlockCombineHashedGraph(*setup, inputBlockTypes, keys, aggregations)
        : BuildGraph(
            *setup, inputBlockTypes, keys, aggregations, true, true, aggregationAst.Get(), false, params.DqNativeVersion, params.DqBlocksStream);
    if (aggregationAst) {
        outputSlots = aggregationAst->OutputSlots;
    }
    const size_t outputWidth = outputSlots.size();
    if constexpr (Spilling) {
        graph->GetContext().SpillerFactory = std::make_shared<TPreallocatedSpillerFactory>();
    }

    if (!transformedBlocks.empty()) {
        blockValues = WrapBlockDatums(transformedBlocks, graph->GetContext());
    } else {
        blockValues = WrapBlockValues(data, graph->GetContext());
    }
    auto blockStream = TUnboxedValuePod(new TPrebuiltBlockStream(blockValues, params.NumRuns));
    graph->GetEntryPoint(0, true)->SetValue(graph->GetContext(), std::move(blockStream));

    if (params.DqVerifyOnly) {
        Verify<LLVM, Spilling>(
            *graph, data, blockValues, keys, aggregations, outputSlots,
            inputTransformAst, aggregationAst.Get(), params.NumRuns,
            params.DqBlockImpl, blockCombineHashed);
        return;
    }

    std::optional<TRunResult> finalResult;
    for (int attempt = 1; attempt <= params.NumAttempts; ++attempt) {
        Cerr << "------ DQ block run " << attempt << " of " << params.NumAttempts << Endl;
        TRunResult result;
        if (params.NumAttempts > 1 || params.EnableVerification) {
            result = RunForked([&] {
                return MeasureGraph<LLVM, Spilling>(*graph, outputWidth);
            });
        } else {
            result = MeasureGraph<LLVM, Spilling>(*graph, outputWidth);
        }
        if (finalResult) {
            MergeRunResults(result, *finalResult);
        } else {
            finalResult = result;
        }
        Cerr << "Run time: " << result.Execution->ThreadTime.MicroSeconds() << "us, cycles: "
             << result.Execution->Cycles << ", instructions: " << result.Execution->Instructions << Endl;
    }

    if (params.EnableVerification) {
        RunForked([&] {
            Verify<LLVM, Spilling>(
                *graph, data, blockValues, keys, aggregations, outputSlots,
                inputTransformAst, aggregationAst.Get(), params.NumRuns,
                params.DqBlockImpl, blockCombineHashed);
            return TRunResult{};
        });
    }

    printout.SubmitMetrics(
        params, *finalResult,
        blockCombineHashed ? "BlockCombineHashedBlock" : "DqHashAggregateBlock",
        LLVM, Spilling);
}

template void RunTestDqBlock<false, false>(TRunParams params, TTestResultCollector& printout);
template void RunTestDqBlock<false, true>(TRunParams params, TTestResultCollector& printout);
template void RunTestDqBlock<true, false>(TRunParams params, TTestResultCollector& printout);
template void RunTestDqBlock<true, true>(TRunParams params, TTestResultCollector& printout);

} // namespace NKikimr::NMiniKQL
