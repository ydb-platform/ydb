#include "knn-distance.h"
#include "knn-serializer.h"

#ifndef BUILD_UDF
#include "remote_embedder.h"
#endif

#include <yql/essentials/public/udf/udf_helpers.h>
#include <yql/essentials/public/udf/udf_type_printer.h>

#include <util/generic/buffer.h>
#include <util/generic/queue.h>
#include <util/stream/format.h>

#include <algorithm>
#include <cmath>
#include <format>
#include <limits>
#include <vector>

using namespace NYql;
using namespace NYql::NUdf;

template <>
struct std::formatter<TStringRef>: std::formatter<std::string_view> {
    template <typename FormatContext>
    auto format(const TStringRef& param, FormatContext& fc) const {
        return std::formatter<std::string_view>::format(std::string_view{param.Data(), param.Size()}, fc);
    }
};

static constexpr const char TagStoredVector[] = "StoredVector";

static constexpr const char TagFloatVector[] = "FloatVector";
using TFloatVector = TTagged<const char*, TagFloatVector>;
static constexpr const char TagFloat16Vector[] = "Float16Vector";
using TFloat16Vector = TTagged<const char*, TagFloat16Vector>;
static constexpr const char TagBFloat16Vector[] = "BFloat16Vector";
using TBFloat16Vector = TTagged<const char*, TagBFloat16Vector>;
static constexpr const char TagFloat8E4M3Vector[] = "Float8E4M3Vector";
using TFloat8E4M3Vector = TTagged<const char*, TagFloat8E4M3Vector>;
static constexpr const char TagFloat8E5M2Vector[] = "Float8E5M2Vector";
using TFloat8E5M2Vector = TTagged<const char*, TagFloat8E5M2Vector>;
static constexpr const char TagInt8Vector[] = "Int8Vector";
using TInt8Vector = TTagged<const char*, TagInt8Vector>;
static constexpr const char TagUint8Vector[] = "Uint8Vector";
using TUint8Vector = TTagged<const char*, TagUint8Vector>;
static constexpr const char TagBitVector[] = "BitVector";
using TBitVector = TTagged<const char*, TagBitVector>;

static constexpr const char TagUint4Vector[] = "Uint4Vector";
using TUint4Vector = TTagged<const char*, TagUint4Vector>;
static constexpr const char TagInt4Vector[] = "Int4Vector";
using TInt4Vector = TTagged<const char*, TagInt4Vector>;

// Saturating conversion accepts the corresponding byte-sized integer lists.
SIMPLE_STRICT_UDF(TToBinaryStringUint4, TUint4Vector(TAutoMap<TListType<ui8>>)) {
    return TKnnVectorSerializer<TUint4, ui8>::Serialize(valueBuilder, args[0]);
}

SIMPLE_STRICT_UDF(TToBinaryStringInt4, TInt4Vector(TAutoMap<TListType<i8>>)) {
    return TKnnVectorSerializer<TInt4, i8>::Serialize(valueBuilder, args[0]);
}

SIMPLE_STRICT_UDF(TToBinaryStringFloat, TFloatVector(TAutoMap<TListType<float>>)) {
    return TKnnVectorSerializer<float>::Serialize(valueBuilder, args[0]);
}

SIMPLE_STRICT_UDF(TToBinaryStringFloat16, TFloat16Vector(TAutoMap<TListType<float>>)) {
    return TKnnVectorSerializer<TFloat16, float>::Serialize(valueBuilder, args[0]);
}

SIMPLE_STRICT_UDF(TToBinaryStringBFloat16, TBFloat16Vector(TAutoMap<TListType<float>>)) {
    return TKnnVectorSerializer<TBFloat16, float>::Serialize(valueBuilder, args[0]);
}

SIMPLE_STRICT_UDF(TToBinaryStringFloat8E4M3, TFloat8E4M3Vector(TAutoMap<TListType<float>>)) {
    return TKnnVectorSerializer<TFloat8E4M3, float>::Serialize(valueBuilder, args[0]);
}

SIMPLE_STRICT_UDF(TToBinaryStringFloat8E5M2, TFloat8E5M2Vector(TAutoMap<TListType<float>>)) {
    return TKnnVectorSerializer<TFloat8E5M2, float>::Serialize(valueBuilder, args[0]);
}

SIMPLE_STRICT_UDF(TToBinaryStringInt8, TInt8Vector(TAutoMap<TListType<i8>>)) {
    return TKnnVectorSerializer<i8>::Serialize(valueBuilder, args[0]);
}

SIMPLE_STRICT_UDF(TToBinaryStringUint8, TUint8Vector(TAutoMap<TListType<ui8>>)) {
    return TKnnVectorSerializer<ui8>::Serialize(valueBuilder, args[0]);
}

template <typename Derived>
class TMultiSignatureBase: public TBoxedValue {
public:
    using TBlockType = void;
    using TTypeAwareMarker = void;

    explicit TMultiSignatureBase(IFunctionTypeInfoBuilder& builder)
        : Pos_{GetSourcePosition(builder)}
    {
    }

    TUnboxedValue Run(const IValueBuilder* valueBuilder, const TUnboxedValuePod* args) const final try {
        return static_cast<const Derived&>(*this).RunImpl(valueBuilder, args);
    } catch (const std::exception&) {
        TStringBuilder sb;
        sb << Pos_ << " ";
        sb << CurrentExceptionMessage();
        sb << Endl << "[" << TStringBuf(Derived::Name()) << "]";
        UdfTerminate(sb.c_str());
    }

    TSourcePosition GetPos() const {
        return Pos_;
    }

protected:
    static TStringRef GetArg(ITypeInfoHelper& typeInfoHelper, const TType*& argType, IFunctionTypeInfoBuilder& builder) {
        TStringRef tag = TagStoredVector;
        if (const auto kind = typeInfoHelper.GetTypeKind(argType); kind == ETypeKind::Null) {
            argType = builder.SimpleType<const char*>();
            return tag;
        }
        const TOptionalTypeInspector optional{typeInfoHelper, argType};
        if (optional) {
            argType = optional.GetItemType();
        }
        const auto* dataType = argType;
        const TTaggedTypeInspector tagged{typeInfoHelper, dataType};
        if (tagged) {
            tag = tagged.GetTag();
            dataType = tagged.GetBaseType();
        }
        const TDataTypeInspector data{typeInfoHelper, dataType};
        if (data && data.GetTypeId() == TDataType<const char*>::Id) {
            return tag;
        }
        return {};
    }

    static bool ValidTag(const TStringRef& tag, std::initializer_list<TStringRef>&& allowedTags) {
        return std::count(allowedTags.begin(), allowedTags.end(), tag) != 0;
    }

    static bool IsVectorTag(const TStringRef& tag) {
        return ValidTag(tag, {
            TagStoredVector, TagFloatVector, TagFloat16Vector, TagBFloat16Vector,
            TagFloat8E4M3Vector, TagFloat8E5M2Vector, TagUint4Vector, TagInt4Vector,
            TagInt8Vector, TagUint8Vector, TagBitVector
        });
    }

    static bool CheckVectorTypes(ITypeInfoHelper& types, const TType*& left, const TType*& right, IFunctionTypeInfoBuilder& builder) {
        const auto* originalLeft = left;
        const auto* originalRight = right;
        const auto leftTag = GetArg(types, left, builder);
        const auto rightTag = GetArg(types, right, builder);

        if (!IsVectorTag(leftTag) || !IsVectorTag(rightTag)) {
            TStringBuilder sb;
            sb << "Both arguments are expected to be results from 'ToBinaryString[Float|Float16|BFloat16|Float8E4M3|Float8E5M2|Uint4|Int4|Int8|Uint8|Bit]' but got '";
            TTypePrinter(types, originalLeft).Out(sb.Out);
            sb << "' and '";
            TTypePrinter(types, originalRight).Out(sb.Out);
            sb << "'";
            builder.SetError(std::move(sb));
            return false;
        }

        if (leftTag != rightTag && leftTag != TagStoredVector && rightTag != TagStoredVector) {
            builder.SetError(std::format("Arguments should have same tags, but '{}' is not equal to '{}'", leftTag, rightTag));
            return false;
        }

        return true;
    }

private:
    TSourcePosition Pos_;
};

template <typename TFrom>
class TToBinaryStringBitImpl: public TMultiSignatureBase<TToBinaryStringBitImpl<TFrom>> {
public:
    using TMultiSignatureBase<TToBinaryStringBitImpl<TFrom>>::TMultiSignatureBase;

    static const TStringRef& Name() {
        static auto name = TStringRef::Of("ToBinaryStringBit");
        return name;
    }

    TUnboxedValue RunImpl(const IValueBuilder* valueBuilder, const TUnboxedValuePod* args) const {
        return TKnnVectorSerializer<bool, TFrom>::Serialize(valueBuilder, args[0]);
    }
};

class TToBinaryStringBit: public TMultiSignatureBase<TToBinaryStringBit> {
public:
    using TMultiSignatureBase::TMultiSignatureBase;

    static const TStringRef& Name() {
        static auto name = TStringRef::Of("ToBinaryStringBit");
        return name;
    }

    static bool DeclareSignature(const TStringRef& name, TType* userType, IFunctionTypeInfoBuilder& builder, bool typesOnly) {
        if (Name() != name) {
            return false;
        }

        auto typeInfoHelper = builder.TypeInfoHelper();
        Y_ENSURE(userType);
        TTupleTypeInspector tuple{*typeInfoHelper, userType};
        Y_ENSURE(tuple);
        Y_ENSURE(tuple.GetElementsCount() > 0);
        TTupleTypeInspector argsTuple{*typeInfoHelper, tuple.GetElementType(0)};
        Y_ENSURE(argsTuple);
        if (argsTuple.GetElementsCount() != 1) {
            builder.SetError("One argument is expected");
            return true;
        }

        auto argType = argsTuple.GetElementType(0);
        if (const auto kind = typeInfoHelper->GetTypeKind(argType); kind == ETypeKind::Null) {
            argType = builder.SimpleType<TListType<float>>();
        }
        if (const TOptionalTypeInspector optional{*typeInfoHelper, argType}; optional) {
            argType = optional.GetItemType();
        }
        auto type = EType::None;
        if (const TListTypeInspector list{*typeInfoHelper, argType}; list) {
            if (const TDataTypeInspector data{*typeInfoHelper, list.GetItemType()}; data) {
                if (data.GetTypeId() == TDataType<double>::Id) {
                    type = EType::Double;
                } else if (data.GetTypeId() == TDataType<float>::Id) {
                    type = EType::Float;
                } else if (data.GetTypeId() == TDataType<ui8>::Id) {
                    type = EType::Uint8;
                } else if (data.GetTypeId() == TDataType<i8>::Id) {
                    type = EType::Int8;
                }
            }
        }
        if (type == EType::None) {
            TStringBuilder sb;
            sb << "'List<Double|Float|Uint8|Int8>' is expected but got '";
            TTypePrinter(*typeInfoHelper, argsTuple.GetElementType(0)).Out(sb.Out);
            sb << "'";
            builder.SetError(std::move(sb));
            return true;
        }

        builder.UserType(userType);
        builder.Args(1)->Add(argType).Flags(ICallablePayload::TArgumentFlags::AutoMap);
        builder.Returns<TBitVector>().IsStrict();

        if (!typesOnly) {
            if (type == EType::Double) {
                builder.Implementation(new TToBinaryStringBitImpl<double>(builder));
            } else if (type == EType::Float) {
                builder.Implementation(new TToBinaryStringBitImpl<float>(builder));
            } else if (type == EType::Uint8) {
                builder.Implementation(new TToBinaryStringBitImpl<ui8>(builder));
            } else if (type == EType::Int8) {
                builder.Implementation(new TToBinaryStringBitImpl<i8>(builder));
            }
        }
        return true;
    }

private:
    enum class EType {
        None,
        Double,
        Float,
        Uint8,
        Int8,
    };
};

class TFloatFromBinaryString: public TMultiSignatureBase<TFloatFromBinaryString> {
public:
    TFloatFromBinaryString(IFunctionTypeInfoBuilder& builder, bool optionalResult)
        : TMultiSignatureBase(builder)
        , OptionalResult_(optionalResult)
    {
    }

    static const TStringRef& Name() {
        static auto name = TStringRef::Of("FloatFromBinaryString");
        return name;
    }

    TUnboxedValue RunImpl(const IValueBuilder* valueBuilder, const TUnboxedValuePod* args) const {
        auto result = TKnnSerializerFacade::Deserialize(valueBuilder, args[0].AsStringRef());
        if (!result && !OptionalResult_) {
            return valueBuilder->NewEmptyList().Release();
        }
        return result;
    }

    static bool DeclareSignature(const TStringRef& name, TType* userType, IFunctionTypeInfoBuilder& builder, bool typesOnly) {
        if (Name() != name) {
            return false;
        }

        auto typeInfoHelper = builder.TypeInfoHelper();
        Y_ENSURE(userType);
        TTupleTypeInspector tuple{*typeInfoHelper, userType};
        Y_ENSURE(tuple);
        Y_ENSURE(tuple.GetElementsCount() > 0);
        TTupleTypeInspector argsTuple{*typeInfoHelper, tuple.GetElementType(0)};
        Y_ENSURE(argsTuple);
        if (argsTuple.GetElementsCount() != 1) {
            builder.SetError("One argument is expected");
            return true;
        }

        auto argType = argsTuple.GetElementType(0);
        auto argTag = GetArg(*typeInfoHelper, argType, builder);
        if (!IsVectorTag(argTag)) {
            TStringBuilder sb;
            sb << "A result from 'ToBinaryString[Float|Float16|BFloat16|Float8E4M3|Float8E5M2|Uint4|Int4|Int8|Uint8|Bit]' is expected as an argument but got '";
            TTypePrinter(*typeInfoHelper, argsTuple.GetElementType(0)).Out(sb.Out);
            sb << "'";
            builder.SetError(std::move(sb));
            return true;
        }

        builder.UserType(userType);
        builder.Args(1)->Add(argType).Flags(ICallablePayload::TArgumentFlags::AutoMap);
        const bool optionalResult = !(ValidTag(argTag, {TagFloatVector, TagFloat16Vector, TagBFloat16Vector, TagFloat8E4M3Vector, TagFloat8E5M2Vector, TagUint4Vector, TagInt4Vector, TagInt8Vector, TagUint8Vector, TagBitVector}) && argType == argsTuple.GetElementType(0));
        if (!optionalResult) {
            builder.Returns<TListType<float>>().IsStrict();
        } else {
            builder.Returns<TOptional<TListType<float>>>().IsStrict();
        }

        if (!typesOnly) {
            builder.Implementation(new TFloatFromBinaryString(builder, optionalResult));
        }
        return true;
    }

private:
    const bool OptionalResult_;
};

template <typename Derived>
class TDistanceBase: public TMultiSignatureBase<Derived> {
    using Base = TMultiSignatureBase<Derived>;

public:
    using Base::Base;

    static bool DeclareSignature(const TStringRef& name, TType* userType, IFunctionTypeInfoBuilder& builder, bool typesOnly) {
        if (Derived::Name() != name) {
            return false;
        }

        auto typeInfoHelper = builder.TypeInfoHelper();
        Y_ENSURE(userType);
        TTupleTypeInspector tuple{*typeInfoHelper, userType};
        Y_ENSURE(tuple);
        Y_ENSURE(tuple.GetElementsCount() > 0);
        TTupleTypeInspector argsTuple{*typeInfoHelper, tuple.GetElementType(0)};
        Y_ENSURE(argsTuple);
        if (argsTuple.GetElementsCount() != 2) {
            builder.SetError("Two arguments are expected");
            return true;
        }

        auto arg0Type = argsTuple.GetElementType(0);
        auto arg1Type = argsTuple.GetElementType(1);
        if (!Base::CheckVectorTypes(*typeInfoHelper, arg0Type, arg1Type, builder)) {
            return true;
        }

        builder.UserType(userType);
        builder.Args(2)->Add(arg0Type).Flags(ICallablePayload::TArgumentFlags::AutoMap).Add(arg1Type).Flags(ICallablePayload::TArgumentFlags::AutoMap);
        builder.Returns<TOptional<float>>().IsStrict();

        if (!typesOnly) {
            builder.Implementation(new Derived(builder));
        }
        return true;
    }
};

class TMmr: public TMultiSignatureBase<TMmr> {
public:
    using TMultiSignatureBase::TMultiSignatureBase;

    static const TStringRef& Name() {
        static auto name = TStringRef::Of("Mmr");
        return name;
    }

    static bool DeclareSignature(const TStringRef& name, TType* userType, IFunctionTypeInfoBuilder& builder, bool typesOnly) {
        if (name != Name()) {
            return false;
        }

        auto types = builder.TypeInfoHelper();
        Y_ENSURE(userType);
        TTupleTypeInspector tuple{*types, userType};
        Y_ENSURE(tuple && tuple.GetElementsCount());
        TTupleTypeInspector args{*types, tuple.GetElementType(0)};
        if (!args || args.GetElementsCount() != 4) {
            builder.SetError("Expected a query vector, a list of (vector, payload) pairs, a limit and a relevance weight");
            return true;
        }

        auto poolType = args.GetElementType(1);
        if (const TOptionalTypeInspector optional{*types, poolType}; optional) {
            poolType = optional.GetItemType();
        }
        const TListTypeInspector list{*types, poolType};
        if (!list) {
            builder.SetError("Expected a list of (vector, payload) pairs");
            return true;
        }
        const TTupleTypeInspector item{*types, list.GetItemType()};
        if (!item || item.GetElementsCount() != 2) {
            builder.SetError("Each candidate must be a (vector, payload) pair");
            return true;
        }

        auto queryType = args.GetElementType(0);
        auto vectorType = item.GetElementType(0);
        if (!CheckVectorTypes(*types, queryType, vectorType, builder)) {
            return true;
        }

        builder.UserType(userType);
        builder.Args(4)
            ->Add(queryType).Flags(ICallablePayload::TArgumentFlags::AutoMap)
            .Add(poolType).Flags(ICallablePayload::TArgumentFlags::AutoMap)
            .Add<ui64>()
            .Add<double>();
        builder.Returns(builder.List()->Item(item.GetElementType(1)).Build()).IsStrict();
        if (!typesOnly) {
            builder.Implementation(new TMmr(builder));
        }
        return true;
    }

    TUnboxedValue RunImpl(const IValueBuilder* valueBuilder, const TUnboxedValuePod* args) const {
        const auto limit = args[2].Get<ui64>();
        const auto weight = args[3].Get<double>();
        Y_ENSURE(weight >= 0 && weight <= 1, "Knn::Mmr requires a relevance weight in [0, 1]");

        const auto query = CheckedVector(args[0]);
        std::vector<TCandidate, TStdAllocatorForUdf<TCandidate>> pool;
        const auto it = args[1].GetListIterator();
        for (TUnboxedValue pair; it.Next(pair);) {
            Y_ENSURE(pool.size() < MaxCandidates, "Knn::Mmr accepts at most " << MaxCandidates << " candidates");
            auto vector = pair.GetElement(0);
            const auto relevance = Cosine(query, CheckedVector(vector));
            pool.push_back({std::move(vector), pair.GetElement(1), relevance});
        }

        const auto count = static_cast<ui32>(std::min<ui64>(limit, pool.size()));
        TUnboxedValue* output = nullptr;
        auto result = valueBuilder->NewArray(count, output);
        TUnboxedValue previous;

        for (ui32 i = 0; i < count; ++i) {
            TCandidate* best = nullptr;
            double bestScore = 0;
            for (auto& candidate : pool) {
                if (!candidate.Vector) {
                    continue;
                }

                double score = candidate.Relevance;
                if (previous && weight < 1) {
                    const auto overlap = Cosine(candidate.Vector.AsStringRef(), previous.AsStringRef());
                    candidate.MaxOverlap = std::max(candidate.MaxOverlap, overlap);
                    score = weight * candidate.Relevance - (1 - weight) * candidate.MaxOverlap;
                }

                if (!best || score > bestScore) {
                    best = &candidate;
                    bestScore = score;
                }
            }

            // Moving out the vector marks a selected entry even when its payload is NULL.
            output[i] = std::move(best->Payload);
            previous = std::move(best->Vector);
        }
        return result;
    }

private:
    // The full pool stays live for up to k rounds of pairwise comparisons.
    static constexpr size_t MaxCandidates = 256;
    static constexpr size_t MaxVectorBytes = 64 * 1024 + HeaderLen;

    struct TCandidate {
        TUnboxedValue Vector;
        TUnboxedValue Payload;
        float Relevance;
        float MaxOverlap = std::numeric_limits<float>::lowest();
    };

    static TStringBuf CheckedVector(const TUnboxedValuePod& value) {
        Y_ENSURE(value, "Knn::Mmr requires non-null vectors");
        const TStringBuf bytes(value.AsStringRef());
        Y_ENSURE(bytes.size() <= MaxVectorBytes, "Knn::Mmr accepts vectors of at most " << MaxVectorBytes << " bytes");
        const auto norm = KnnDistance<>::DotProduct(bytes, bytes);
        // Knn::CosineSimilarity uses sqrt(ll * rr) in Float32 and returns 1 for a zero denominator.
        Y_ENSURE(norm && *norm >= 0x1p-62f && *norm <= 0x1p63f,
            "Knn::Mmr requires valid, nonzero vectors with finite, safely scaled norms");
        return bytes;
    }

    static float Cosine(TStringBuf left, TStringBuf right) {
        const auto value = KnnDistance<>::CosineSimilarity(left, right);
        Y_ENSURE(value && std::isfinite(*value), "Knn::Mmr requires vectors with the same format and dimension");
        return *value;
    }
};

class TInnerProductSimilarity: public TDistanceBase<TInnerProductSimilarity> {
public:
    using TDistanceBase::TDistanceBase;

    static const TStringRef& Name() {
        static auto name = TStringRef::Of("InnerProductSimilarity");
        return name;
    }

    TUnboxedValue RunImpl(const IValueBuilder* valueBuilder, const TUnboxedValuePod* args) const {
        Y_UNUSED(valueBuilder);
        const auto ret = KnnDistance<>::DotProduct(args[0].AsStringRef(), args[1].AsStringRef());
        if (Y_UNLIKELY(!ret)) {
            return {};
        }
        return TUnboxedValuePod{*ret};
    }
};

class TCosineSimilarity: public TDistanceBase<TCosineSimilarity> {
public:
    using TDistanceBase::TDistanceBase;

    static const TStringRef& Name() {
        static auto name = TStringRef::Of("CosineSimilarity");
        return name;
    }

    TUnboxedValue RunImpl(const IValueBuilder* valueBuilder, const TUnboxedValuePod* args) const {
        Y_UNUSED(valueBuilder);
        const auto ret = KnnDistance<>::CosineSimilarity(args[0].AsStringRef(), args[1].AsStringRef());
        if (Y_UNLIKELY(!ret)) {
            return {};
        }
        return TUnboxedValuePod{*ret};
    }
};

class TCosineDistance: public TDistanceBase<TCosineDistance> {
public:
    using TDistanceBase::TDistanceBase;

    static const TStringRef& Name() {
        static auto name = TStringRef::Of("CosineDistance");
        return name;
    }

    TUnboxedValue RunImpl(const IValueBuilder* valueBuilder, const TUnboxedValuePod* args) const {
        Y_UNUSED(valueBuilder);
        const auto ret = KnnDistance<>::CosineSimilarity(args[0].AsStringRef(), args[1].AsStringRef());
        if (Y_UNLIKELY(!ret)) {
            return {};
        }
        return TUnboxedValuePod{1 - *ret};
    }
};

class TManhattanDistance: public TDistanceBase<TManhattanDistance> {
public:
    using TDistanceBase::TDistanceBase;

    static const TStringRef& Name() {
        static auto name = TStringRef::Of("ManhattanDistance");
        return name;
    }

    TUnboxedValue RunImpl(const IValueBuilder* valueBuilder, const TUnboxedValuePod* args) const {
        Y_UNUSED(valueBuilder);
        const auto ret = KnnDistance<>::ManhattanDistance(args[0].AsStringRef(), args[1].AsStringRef());
        if (Y_UNLIKELY(!ret)) {
            return {};
        }
        return TUnboxedValuePod{*ret};
    }
};

class TEuclideanDistance: public TDistanceBase<TEuclideanDistance> {
public:
    using TDistanceBase::TDistanceBase;

    static const TStringRef& Name() {
        static auto name = TStringRef::Of("EuclideanDistance");
        return name;
    }

    TUnboxedValue RunImpl(const IValueBuilder* valueBuilder, const TUnboxedValuePod* args) const {
        Y_UNUSED(valueBuilder);
        const auto ret = KnnDistance<>::EuclideanDistance(args[0].AsStringRef(), args[1].AsStringRef());
        if (Y_UNLIKELY(!ret)) {
            return {};
        }
        return TUnboxedValuePod{*ret};
    }
};

SIMPLE_STRICT_UDF(TVectorFormatError, TOptional<TUtf8>(char*, ui8, ui32)) {
    const auto data = TStringBuf(args[0].AsStringRef());
    const auto format = static_cast<EFormat>(args[1].Get<ui8>());
    const auto dimensions = args[2].Get<ui32>();
    size_t elementSize;
    switch (format) {
        case EFormat::FloatVector:
            elementSize = sizeof(float);
            break;
        case EFormat::Float16Vector:
        case EFormat::BFloat16Vector:
            elementSize = sizeof(TFloat16);
            break;
        case EFormat::Uint8Vector:
        case EFormat::Int8Vector:
        case EFormat::Float8E4M3Vector:
        case EFormat::Float8E5M2Vector:
        case EFormat::BitVector:
        case EFormat::Uint4Vector:
        case EFormat::Int4Vector:
            elementSize = 1;
            break;
        default:
            return valueBuilder->NewString("Unknown vector format");
    }
    if (NKnnVectorSerialization::IsExpectedFormat(data, format, dimensions, elementSize)) {
        return {};
    }
    return valueBuilder->NewString(NKnnVectorSerialization::FormatError(data, format, dimensions, elementSize));
}

// TODO IR for Distance functions?

#ifdef BUILD_UDF
#define KNN_STATIC_UDFS
#else
#define KNN_STATIC_UDFS NKnn::TRemoteEmbedder,
#endif

SIMPLE_MODULE(TKnnModule,
              TToBinaryStringFloat,
              TToBinaryStringFloat16,
              TToBinaryStringBFloat16,
              TToBinaryStringFloat8E4M3,
              TToBinaryStringFloat8E5M2,
              TToBinaryStringUint4,
              TToBinaryStringInt4,
              TToBinaryStringInt8,
              TToBinaryStringUint8,
              TToBinaryStringBit,
              TFloatFromBinaryString,
              TVectorFormatError,
              TInnerProductSimilarity,
              TCosineSimilarity,
              TCosineDistance,
              TMmr,
              TManhattanDistance,
              KNN_STATIC_UDFS
              TEuclideanDistance)

#undef KNN_STATIC_UDFS

REGISTER_MODULES(TKnnModule)
