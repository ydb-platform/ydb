#include "functions.h"

#include <util/generic/hash.h>
#include <util/generic/singleton.h>
#include <util/string/cast.h>
#include <util/system/yassert.h>

namespace NYql::NSpark {
namespace {

class TFunctionRegistry {
public:
    const TFunction* Find(const TString& name) const {
        return Functions_.FindPtr(name);
    }

    const TAggregateFunction& GetAggregate(TStringBuf name) const {
        const auto* information = Find(TString(name));
        if (information && !information->BindingName.empty()) {
            name = information->BindingName;
        }
        const auto function = AggregateFunctions_.find(name);
        Y_ENSURE(function != AggregateFunctions_.end(), "Missing Spark aggregate implementation: " << name);
        Y_ENSURE(function->second.Arity > 0 && function->second.YqlNames.size() == function->second.Arity,
                 "Invalid Spark aggregate arity: " << name);
        Y_ENSURE(function->second.Arity == 1 || !function->second.PreprocessorBinding.empty(),
                 "Spark aggregate with multiple inputs requires a preprocessor: " << name);
        Y_ENSURE(function->second.Arity == 1 || !function->second.PostprocessorBinding.empty(),
                 "Spark aggregate with multiple results requires a postprocessor: " << name);
        return function->second;
    }

    void Enumerate(const std::function<void(const TString& name, const TFunction& function)>& callback) const {
        for (const auto& [name, function] : Functions_) {
            callback(name, function);
        }
    }

private:
    const THashMap<TStringBuf, TAggregateFunction> AggregateFunctions_ = {
        {"count", {.YqlNames = {"count"}, .PostprocessorBinding = "aggregate_count_post"}},
        {"min", {.YqlNames = {"min"}, .PreprocessorBinding = "aggregate_minmax_pre", .PostprocessorBinding = "aggregate_nullable_post"}},
        {"max", {.YqlNames = {"max"}, .PreprocessorBinding = "aggregate_minmax_pre", .PostprocessorBinding = "aggregate_nullable_post"}},
        {"first", {.YqlNames = {"first"}, .PreprocessorBinding = "aggregate_value_pre", .PostprocessorBinding = "aggregate_value_post", .HasNullTreatment = true}},
        {"last", {.YqlNames = {"last"}, .PreprocessorBinding = "aggregate_value_pre", .PostprocessorBinding = "aggregate_value_post", .HasNullTreatment = true}},
        {"any_value", {.YqlNames = {"some"}, .PreprocessorBinding = "aggregate_value_pre", .PostprocessorBinding = "aggregate_value_post", .HasNullTreatment = true}},
        {"avg", {.YqlNames = {"avg"}, .PreprocessorBinding = "aggregate_numeric_pre", .PostprocessorBinding = "aggregate_nullable_post"}},
        {"sum", {.Arity = 2, .YqlNames = {"checked_sum", "count"}, .PreprocessorBinding = "aggregate_sum_pre", .PostprocessorBinding = "aggregate_sum_post"}},
        {"count_if", {.YqlNames = {"count_if"}, .PreprocessorBinding = "boolean_argument", .PostprocessorBinding = "aggregate_count_post"}},
        {"bool_and", {.YqlNames = {"min"}, .PreprocessorBinding = "boolean_argument"}},
        {"bool_or", {.YqlNames = {"max"}, .PreprocessorBinding = "boolean_argument"}},
        {"bit_and", {.YqlNames = {"bit_and"}, .PreprocessorBinding = "aggregate_bitwise_pre", .PostprocessorBinding = "aggregate_bitwise_post"}},
        {"bit_or", {.YqlNames = {"bit_or"}, .PreprocessorBinding = "aggregate_bitwise_pre", .PostprocessorBinding = "aggregate_bitwise_post"}},
        {"bit_xor", {.YqlNames = {"bit_xor"}, .PreprocessorBinding = "aggregate_bitwise_pre", .PostprocessorBinding = "aggregate_bitwise_post"}},
    };

    const THashMap<TString, TFunction> Functions_ = {
        {"array", {.BindingName = "", .MinArgs = 0, .MaxArgs = Max<ui32>(), .ArgNames = {"expr"}}},
        {"get", {.BindingName = "get", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"array", "index"}}},
        {"element_at", {.BindingName = "element_at", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"array", "index"}}},
        {"try_element_at", {.BindingName = "try_element_at", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"array", "index"}}},
        {"array_transform", {.BindingName = "array_transform", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr", "func"}}},
        {"array_transform_indexed", {.BindingName = "array_transform_indexed", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr", "func"}}},
        {"array_filter", {.BindingName = "array_filter", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr", "func"}}},
        {"array_filter_indexed", {.BindingName = "array_filter_indexed", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr", "func"}}},
        {"array_exists", {.BindingName = "array_exists", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr", "pred"}}},
        {"array_forall", {.BindingName = "array_forall", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr", "pred"}}},
        {"transform", {.BindingName = "array_transform", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr", "func"}}},
        {"filter", {.BindingName = "array_filter", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr", "func"}}},
        {"exists", {.BindingName = "array_exists", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr", "pred"}}},
        {"forall", {.BindingName = "array_forall", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr", "pred"}}},
        {"count", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true, .ArgNames = {"expr"}}},
        {"min", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true, .ArgNames = {"expr"}}},
        {"max", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true, .ArgNames = {"expr"}}},
        {"first", {.BindingName = "", .MinArgs = 1, .MaxArgs = 2, .IsAggregate = true, .ArgNames = {"expr", "isIgnoreNull"}}},
        {"last", {.BindingName = "", .MinArgs = 1, .MaxArgs = 2, .IsAggregate = true, .ArgNames = {"expr", "isIgnoreNull"}}},
        {"any_value", {.BindingName = "", .MinArgs = 1, .MaxArgs = 2, .IsAggregate = true, .ArgNames = {"expr", "isIgnoreNull"}}},
        {"avg", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true, .ArgNames = {"expr"}}},
        {"sum", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true, .ArgNames = {"expr"}}},
        {"mean", {.BindingName = "avg", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true, .ArgNames = {"expr"}}},
        {"count_if", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true, .ArgNames = {"expr"}}},
        {"bool_and", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true, .ArgNames = {"expr"}}},
        {"bool_or", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true, .ArgNames = {"expr"}}},
        {"every", {.BindingName = "bool_and", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true, .ArgNames = {"expr"}}},
        {"bit_and", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true, .ArgNames = {"expr"}}},
        {"bit_or", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true, .ArgNames = {"expr"}}},
        {"bit_xor", {.BindingName = "", .MinArgs = 1, .MaxArgs = 1, .IsAggregate = true, .ArgNames = {"expr"}}},
        {"concat", {.BindingName = "", .MinArgs = 2, .MaxArgs = Max<ui32>(), .ArgNames = {"col1", "col2"}}},
        {"raise_error", {.BindingName = "raise_error_1", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"nullif", {.BindingName = "nullif", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr1", "expr2"}}},
        {"nullifzero", {.BindingName = "nullifzero", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"equal_null", {.BindingName = "equal_null", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr1", "expr2"}}},
        {"isnull", {.BindingName = "isnull", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"isnotnull", {.BindingName = "isnotnull", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"ifnull", {.BindingName = "ifnull", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr1", "expr2"}}},
        {"coalesce", {.BindingName = "", .MinArgs = 1, .MaxArgs = 2, .ArgNames = {"expr1", "expr2"}}},
        {"between", {.BindingName = "between", .MinArgs = 3, .MaxArgs = 3, .ArgNames = {"input", "lower", "upper"}}},
        {"if", {.BindingName = "if", .MinArgs = 3, .MaxArgs = 3, .ArgNames = {"expr1", "expr2", "expr3"}}},
        {"nvl", {.BindingName = "ifnull", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr1", "expr2"}}}, // ifnull
        {"nvl2", {.BindingName = "nvl2", .MinArgs = 3, .MaxArgs = 3, .ArgNames = {"expr1", "expr2", "expr3"}}},
        {"startswith", {.BindingName = "startswith", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"left", "right"}}},
        {"endswith", {.BindingName = "endswith", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"left", "right"}}},
        {"contains", {.BindingName = "contains", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"left", "right"}}},
        {"instr", {.BindingName = "instr", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"str", "substr"}}},
        {"locate", {.BindingName = "locate", .MinArgs = 2, .MaxArgs = 3, .ArgNames = {"substr", "str", "pos"}}},
        {"position", {.BindingName = "locate", .MinArgs = 2, .MaxArgs = 3, .ArgNames = {"substr", "str", "pos"}}}, // locate
        {"levenshtein", {.BindingName = "levenshtein", .MinArgs = 2, .MaxArgs = 3, .ArgNames = {"str1", "str2", "threshold"}}},
        {"base64", {.BindingName = "base64", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"bin"}}},
        {"hex", {.BindingName = "hex", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"bin", {.BindingName = "bin", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"chr", {.BindingName = "chr", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"char", {.BindingName = "chr", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}}, // chr
        {"unhex", {.BindingName = "unhex", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"md5", {.BindingName = "md5", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"crc32", {.BindingName = "crc32", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"sha1", {.BindingName = "sha1", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"sha", {.BindingName = "sha1", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}}, // sha1
        {"sha2", {.BindingName = "sha2", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr", "bitLength"}}},
        {"unbase64", {.BindingName = "unbase64", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"str"}}},
        {"quote", {.BindingName = "quote", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"str"}}},
        {"soundex", {.BindingName = "soundex", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"str"}}},
        {"overlay", {.BindingName = "overlay", .MinArgs = 4, .MaxArgs = 4, .ArgNames = {"input", "replace", "pos", "len"}}},
        {"reverse", {.BindingName = "reverse", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"substring", {.BindingName = "substring", .MinArgs = 2, .MaxArgs = 3, .ArgNames = {"str", "pos", "len"}}},
        {"left", {.BindingName = "left", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"str", "len"}}},
        {"right", {.BindingName = "right", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"str", "len"}}},
        {"substr", {.BindingName = "substring", .MinArgs = 2, .MaxArgs = 3, .ArgNames = {"str", "pos", "len"}}}, // substring
        {"lpad", {.BindingName = "lpad", .MinArgs = 2, .MaxArgs = 3, .ArgNames = {"str", "len", "pad"}}},
        {"rpad", {.BindingName = "rpad", .MinArgs = 2, .MaxArgs = 3, .ArgNames = {"str", "len", "pad"}}},
        {"replace", {.BindingName = "replace", .MinArgs = 2, .MaxArgs = 3, .ArgNames = {"str", "search", "replace"}}},
        {"translate", {.BindingName = "translate", .MinArgs = 3, .MaxArgs = 3, .ArgNames = {"input", "from", "to"}}},
        {"trim", {.BindingName = "trim", .MinArgs = 1, .MaxArgs = 2, .ArgNames = {"str", "trimStr"}}},
        {"btrim", {.BindingName = "btrim", .MinArgs = 1, .MaxArgs = 2, .ArgNames = {"str", "trimStr"}}},
        {"ltrim", {.BindingName = "ltrim", .MinArgs = 1, .MaxArgs = 2, .ArgNames = {"str", "trimStr"}}},
        {"rtrim", {.BindingName = "rtrim", .MinArgs = 1, .MaxArgs = 2, .ArgNames = {"str", "trimStr"}}},
        {"repeat", {.BindingName = "repeat", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"str", "n"}}},
        {"space", {.BindingName = "space", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"n"}}},
        {"split_part", {.BindingName = "split_part", .MinArgs = 3, .MaxArgs = 3, .ArgNames = {"str", "delimiter", "partNum"}}},
        {"find_in_set", {.BindingName = "find_in_set", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"str", "str_array"}}},
        {"lower", {.BindingName = "lower", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"str"}}},
        {"lcase", {.BindingName = "lower", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"str"}}}, // lower
        {"upper", {.BindingName = "upper", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"str"}}},
        {"ucase", {.BindingName = "upper", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"str"}}}, // upper
        {"length", {.BindingName = "length", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"len", {.BindingName = "length", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},              // length
        {"char_length", {.BindingName = "length", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},      // length
        {"character_length", {.BindingName = "length", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}}, // length
        {"octet_length", {.BindingName = "octet_length", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"bit_length", {.BindingName = "bit_length", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"abs", {.BindingName = "abs", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"isnan", {.BindingName = "isnan", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"is_valid_utf8", {.BindingName = "is_valid_utf8", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"str"}}},
        {"try_validate_utf8", {.BindingName = "try_validate_utf8", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"str"}}},
        {"validate_utf8", {.BindingName = "validate_utf8", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"str"}}},
        {"nanvl", {.BindingName = "nanvl", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr1", "expr2"}}},
        {"shiftleft", {.BindingName = "shiftleft", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"base", "exp"}}},
        {"shiftright", {.BindingName = "shiftright", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"base", "expr"}}},
        {"shiftrightunsigned", {.BindingName = "shiftrightunsigned", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"base", "expr"}}},
        {"bit_count", {.BindingName = "bit_count", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"bit_get", {.BindingName = "bit_get", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr", "pos"}}},
        {"getbit", {.BindingName = "bit_get", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr", "pos"}}}, // bit_get
        {"factorial", {.BindingName = "factorial", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"positive", {.BindingName = "positive", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"negative", {.BindingName = "negative", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"try_add", {.BindingName = "try_add", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr1", "expr2"}}},
        {"try_subtract", {.BindingName = "try_subtract", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr1", "expr2"}}},
        {"try_multiply", {.BindingName = "try_multiply", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr1", "expr2"}}},
        {"try_divide", {.BindingName = "try_divide", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"dividend", "divisor"}}},
        {"try_mod", {.BindingName = "try_mod", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"dividend", "divisor"}}},
        {"mod", {.BindingName = "mod", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr1", "expr2"}}},
        {"div", {.BindingName = "div", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr1", "expr2"}}},
        {"sqrt", {.BindingName = "sqrt", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"ceil", {.BindingName = "ceil", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"ceiling", {.BindingName = "ceil", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}}, // ceil
        {"floor", {.BindingName = "floor", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"round", {.BindingName = "round", .MinArgs = 1, .MaxArgs = 2, .ArgNames = {"expr", "d"}}},
        {"cbrt", {.BindingName = "cbrt", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"cot", {.BindingName = "cot", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"sec", {.BindingName = "sec", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"csc", {.BindingName = "csc", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"acos", {.BindingName = "acos", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"acosh", {.BindingName = "acosh", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"asin", {.BindingName = "asin", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"atan", {.BindingName = "atan", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"cosh", {.BindingName = "cosh", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"sinh", {.BindingName = "sinh", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"tanh", {.BindingName = "tanh", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"sin", {.BindingName = "sin", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"cos", {.BindingName = "cos", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"tan", {.BindingName = "tan", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"exp", {.BindingName = "exp", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"expm1", {.BindingName = "expm1", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"e", {.BindingName = "e", .MinArgs = 0, .MaxArgs = 0, .ArgNames = {}}},
        {"pi", {.BindingName = "pi", .MinArgs = 0, .MaxArgs = 0, .ArgNames = {}}},
        {"current_date", {.BindingName = "current_date", .MinArgs = 0, .MaxArgs = 0, .ArgNames = {}}},
        {"current_user", {.BindingName = "current_user", .MinArgs = 0, .MaxArgs = 0, .ArgNames = {}}},
        {"user", {.BindingName = "current_user", .MinArgs = 0, .MaxArgs = 0, .ArgNames = {}}},
        {"session_user", {.BindingName = "current_user", .MinArgs = 0, .MaxArgs = 0, .ArgNames = {}}},
        {"current_timestamp", {.BindingName = "current_timestamp", .MinArgs = 0, .MaxArgs = 0, .ArgNames = {}}},
        {"year", {.BindingName = "year", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"date"}}},
        {"quarter", {.BindingName = "quarter", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"date"}}},
        {"month", {.BindingName = "month", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"date"}}},
        {"day", {.BindingName = "dayofmonth", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"date"}}},
        {"dayofmonth", {.BindingName = "dayofmonth", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"date"}}},
        {"dayofyear", {.BindingName = "dayofyear", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"date"}}},
        {"dayofweek", {.BindingName = "dayofweek", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"date"}}},
        {"weekday", {.BindingName = "weekday", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"date"}}},
        {"weekofyear", {.BindingName = "weekofyear", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"date"}}},
        {"hour", {.BindingName = "hour", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"minute", {.BindingName = "minute", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"second", {.BindingName = "second", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"log1p", {.BindingName = "log1p", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"log", {.BindingName = "log", .MinArgs = 1, .MaxArgs = 2, .ArgNames = {"base", "expr"}}},
        {"ln", {.BindingName = "ln", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}}, // log
        {"log10", {.BindingName = "log10", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"log2", {.BindingName = "log2", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"asinh", {.BindingName = "asinh", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"atanh", {.BindingName = "atanh", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"rint", {.BindingName = "rint", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"sign", {.BindingName = "sign", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"signum", {.BindingName = "sign", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}}, // sign
        {"degrees", {.BindingName = "degrees", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"radians", {.BindingName = "radians", .MinArgs = 1, .MaxArgs = 1, .ArgNames = {"expr"}}},
        {"atan2", {.BindingName = "atan2", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"exprY", "exprX"}}},
        {"hypot", {.BindingName = "hypot", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr1", "expr2"}}},
        {"pow", {.BindingName = "pow", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr1", "expr2"}}},
        {"power", {.BindingName = "pow", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr1", "expr2"}}}, // pow
        {"pmod", {.BindingName = "pmod", .MinArgs = 2, .MaxArgs = 2, .ArgNames = {"expr1", "expr2"}}},
    };
};

} // namespace

const TFunction* FindFunction(const TString& name) {
    return Singleton<TFunctionRegistry>()->Find(name);
}

const TAggregateFunction& GetAggregateFunction(TStringBuf name) {
    return Singleton<TFunctionRegistry>()->GetAggregate(name);
}

const TFunction* FindYqlFunction(const TString& name) {
    if (name == "raise_error") {
        static const TFunction RaiseError{.BindingName = "raise_error", .MinArgs = 1, .MaxArgs = 2, .ArgNames = {"expr", "return_type"}};
        return &RaiseError;
    }
    return FindFunction(name);
}

TString TFunction::GetBindingName(ui32 argumentCount) const {
    TString bindingName = BindingName;
    if (MinArgs != MaxArgs) {
        bindingName += '_';
        bindingName += ToString(argumentCount);
    }
    return bindingName;
}

void EnumerateFunctions(const std::function<void(const TString& name, const TFunction& function)>& callback) {
    Singleton<TFunctionRegistry>()->Enumerate(callback);
}

} // namespace NYql::NSpark
