#pragma once

#include <ydb/library/yql/dq/comp_nodes/hash_join_utils/join_defs.h>
#include <ydb/library/yql/dq/comp_nodes/hash_join_utils/scalar_layout_converter.h>

#include <yql/essentials/minikql/computation/mkql_computation_node.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_impl.h>
#include <yql/essentials/minikql/mkql_node.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_type_builder.h>
#include <yql/essentials/public/udf/udf_terminator.h>
#include <yql/essentials/public/udf/udf_types.h>

#include <util/generic/hash.h>
#include <util/string/builder.h>
#include <util/system/unaligned_mem.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

namespace NKikimr::NMiniKQL {

namespace NNativeJoinFilter {

enum class EValKind : ui8 {
    Bool,
    Int8,
    Uint8,
    Int16,
    Uint16,
    Int32,
    Uint32,
    Int64,
    Uint64,
    Float,
    Double,
    String,
};

enum class ECmpOp : ui8 {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
};

enum class EArithOp : ui8 {
    Add,
    Sub,
    Mul,
    Div,
    Neg,
};

enum class EOp : ui8 {
    LoadCol,
    ColExists,
    PushConst,
    PushNull,
    Cmp,
    CmpSU,
    CmpUS,
    Arith,
    And,
    Or,
    Xor,
    Not,
    Coalesce,
    Exists,
    Unwrap,
    Widen,
};

struct TColRef {
    ESide Side = ESide::Probe;
    ui32 UserIdx = 0;
};

struct TBoundCol {
    ESide Side = ESide::Probe;
    bool Nullable = true;
    bool Required = false;
    ui32 BitmaskByte = 0;
    ui8 BitmaskMask = 0;
    ui32 DataOffset = 0;
    ui32 DataSize = 0;
    ui32 UnwrapErrorIdx = 0;
};

struct TConstVal {
    union {
        bool Bool;
        i8 I8;
        ui8 U8;
        i16 I16;
        ui16 U16;
        i32 I32;
        ui32 U32;
        i64 I64;
        ui64 U64;
        float F32;
        double F64;
    };
    ui32 StrIdx = 0;
    TConstVal() noexcept : U64(0) {}
};

struct TInstr {
    EOp Op = EOp::PushNull;
    EValKind Kind = EValKind::Bool;
    EValKind SrcKind = EValKind::Bool;
    ui8 SubOp = 0;
    bool Required = false;
    TColRef ColRef{};
    TBoundCol Bound{};
    TConstVal Const{};
    ui32 UnwrapErrorIdx = 0;
};

[[noreturn]] inline void ThrowUnwrapError(std::string_view message) {
    const std::string text(message);
    UdfTerminate(text.c_str());
}

struct TStrSeg {
    std::string_view Prefix;
    std::string_view Tail;
};

struct TVal {
    bool Null = true;
    union {
        bool Bool;
        i8 I8;
        ui8 U8;
        i16 I16;
        ui16 U16;
        i32 I32;
        ui32 U32;
        i64 I64;
        ui64 U64;
        float F32;
        double F64;
    };
    TStrSeg Str{};
    TVal() noexcept : U64(0) {}
};

inline bool IsSignedInt(EValKind k) noexcept {
    return k == EValKind::Int8 || k == EValKind::Int16 || k == EValKind::Int32 || k == EValKind::Int64;
}

inline bool IsUnsignedInt(EValKind k) noexcept {
    return k == EValKind::Uint8 || k == EValKind::Uint16 || k == EValKind::Uint32 || k == EValKind::Uint64;
}

inline bool IsFloatKind(EValKind k) noexcept {
    return k == EValKind::Float || k == EValKind::Double;
}

inline bool IsFixedNumeric(EValKind k) noexcept {
    return IsSignedInt(k) || IsUnsignedInt(k) || IsFloatKind(k);
}

inline ui32 ExpectedFixedSize(EValKind k) noexcept {
    switch (k) {
        case EValKind::Bool:
        case EValKind::Int8:
        case EValKind::Uint8:
            return 1;
        case EValKind::Int16:
        case EValKind::Uint16:
            return 2;
        case EValKind::Int32:
        case EValKind::Uint32:
        case EValKind::Float:
            return 4;
        case EValKind::Int64:
        case EValKind::Uint64:
        case EValKind::Double:
            return 8;
        case EValKind::String:
            return 0;
    }
    return 0;
}

inline std::optional<EValKind> SlotToKind(NUdf::EDataSlot slot) noexcept {
    switch (slot) {
        case NUdf::EDataSlot::Bool:
            return EValKind::Bool;
        case NUdf::EDataSlot::Int8:
            return EValKind::Int8;
        case NUdf::EDataSlot::Uint8:
            return EValKind::Uint8;
        case NUdf::EDataSlot::Int16:
            return EValKind::Int16;
        case NUdf::EDataSlot::Uint16:
        case NUdf::EDataSlot::Date:
            return EValKind::Uint16;
        case NUdf::EDataSlot::Int32:
        case NUdf::EDataSlot::Date32:
            return EValKind::Int32;
        case NUdf::EDataSlot::Uint32:
        case NUdf::EDataSlot::Datetime:
            return EValKind::Uint32;
        case NUdf::EDataSlot::Int64:
        case NUdf::EDataSlot::Interval:
        case NUdf::EDataSlot::Datetime64:
        case NUdf::EDataSlot::Timestamp64:
        case NUdf::EDataSlot::Interval64:
            return EValKind::Int64;
        case NUdf::EDataSlot::Uint64:
        case NUdf::EDataSlot::Timestamp:
            return EValKind::Uint64;
        case NUdf::EDataSlot::Float:
            return EValKind::Float;
        case NUdf::EDataSlot::Double:
            return EValKind::Double;
        case NUdf::EDataSlot::String:
        case NUdf::EDataSlot::Utf8:
            return EValKind::String;
        default:
            return std::nullopt;
    }
}

inline bool UnpackSimpleDataType(const TType* type, EValKind& kind, bool& isOptional) noexcept {
    isOptional = false;
    if (type->IsOptional()) {
        isOptional = true;
        type = static_cast<const TOptionalType*>(type)->GetItemType();
    }
    if (!type->IsData()) {
        return false;
    }
    const auto slot = static_cast<const TDataType*>(type)->GetDataSlot();
    if (!slot) {
        return false;
    }
    const auto k = SlotToKind(*slot);
    if (!k) {
        return false;
    }
    kind = *k;
    return true;
}

inline ECmpOp FlipCmp(ECmpOp op) noexcept {
    switch (op) {
        case ECmpOp::Eq: return ECmpOp::Eq;
        case ECmpOp::Ne: return ECmpOp::Ne;
        case ECmpOp::Lt: return ECmpOp::Gt;
        case ECmpOp::Le: return ECmpOp::Ge;
        case ECmpOp::Gt: return ECmpOp::Lt;
        case ECmpOp::Ge: return ECmpOp::Le;
    }
    return op;
}

template <typename T>
Y_FORCE_INLINE bool ApplyCmp(ECmpOp op, T a, T b) noexcept {
    switch (op) {
        case ECmpOp::Eq: return a == b;
        case ECmpOp::Ne: return a != b;
        case ECmpOp::Lt: return a < b;
        case ECmpOp::Le: return a <= b;
        case ECmpOp::Gt: return a > b;
        case ECmpOp::Ge: return a >= b;
    }
    return false;
}

Y_FORCE_INLINE bool ApplyCmpSU(ECmpOp op, i64 s, ui64 u) noexcept {
    if (s < 0) {
        return op == ECmpOp::Lt || op == ECmpOp::Le || op == ECmpOp::Ne;
    }
    return ApplyCmp(op, static_cast<ui64>(s), u);
}

Y_FORCE_INLINE int CompareSegStr(TStrSeg a, TStrSeg b) noexcept {
    size_t aOff = 0;
    size_t bOff = 0;
    bool aInTail = false;
    bool bInTail = false;
    while (true) {
        std::string_view sa = aInTail ? a.Tail.substr(aOff) : a.Prefix.substr(aOff);
        if (sa.empty() && !aInTail) {
            aInTail = true;
            aOff = 0;
            sa = a.Tail;
        }
        std::string_view sb = bInTail ? b.Tail.substr(bOff) : b.Prefix.substr(bOff);
        if (sb.empty() && !bInTail) {
            bInTail = true;
            bOff = 0;
            sb = b.Tail;
        }
        if (sa.empty() || sb.empty()) {
            if (sa.empty() && sb.empty()) {
                return 0;
            }
            return sa.empty() ? -1 : 1;
        }
        const size_t n = std::min(sa.size(), sb.size());
        const int c = std::memcmp(sa.data(), sb.data(), n);
        if (c != 0) {
            return c;
        }
        aOff += n;
        bOff += n;
    }
}

Y_FORCE_INLINE TStrSeg ReadVarStr(TSingleTuple tuple, const TBoundCol& col) noexcept {
    const ui8* ptr = tuple.PackedData + col.DataOffset;
    const ui8 sizeOrMarker = ReadUnaligned<ui8>(ptr);
    if (Y_LIKELY(sizeOrMarker < 255)) {
        return {std::string_view(reinterpret_cast<const char*>(ptr + 1), sizeOrMarker), {}};
    }
    const ui32 prefixSize = col.DataSize - 1 - 2 * sizeof(ui32);
    const ui32 overflowOffset = ReadUnaligned<ui32>(ptr + 1);
    const ui32 overflowSize = ReadUnaligned<ui32>(ptr + 1 + sizeof(ui32));
    return {
        std::string_view(reinterpret_cast<const char*>(ptr + 1 + 2 * sizeof(ui32)), prefixSize),
        std::string_view(reinterpret_cast<const char*>(tuple.OverflowBegin + overflowOffset), overflowSize),
    };
}

Y_FORCE_INLINE bool IsColNull(TSingleTuple tuple, const TBoundCol& col) noexcept {
    return col.Nullable && ((tuple.PackedData[col.BitmaskByte] & col.BitmaskMask) == 0);
}

Y_FORCE_INLINE TVal LoadBoundCol(TSingleTuple tuple, EValKind kind, const TBoundCol& col) noexcept {
    TVal v;
    if (IsColNull(tuple, col)) {
        v.Null = true;
        return v;
    }
    v.Null = false;
    const ui8* ptr = tuple.PackedData + col.DataOffset;
    switch (kind) {
        case EValKind::Bool: v.Bool = ReadUnaligned<ui8>(ptr) != 0; break;
        case EValKind::Int8: v.I8 = ReadUnaligned<i8>(ptr); break;
        case EValKind::Uint8: v.U8 = ReadUnaligned<ui8>(ptr); break;
        case EValKind::Int16: v.I16 = ReadUnaligned<i16>(ptr); break;
        case EValKind::Uint16: v.U16 = ReadUnaligned<ui16>(ptr); break;
        case EValKind::Int32: v.I32 = ReadUnaligned<i32>(ptr); break;
        case EValKind::Uint32: v.U32 = ReadUnaligned<ui32>(ptr); break;
        case EValKind::Int64: v.I64 = ReadUnaligned<i64>(ptr); break;
        case EValKind::Uint64: v.U64 = ReadUnaligned<ui64>(ptr); break;
        case EValKind::Float: v.F32 = ReadUnaligned<float>(ptr); break;
        case EValKind::Double: v.F64 = ReadUnaligned<double>(ptr); break;
        case EValKind::String: v.Str = ReadVarStr(tuple, col); break;
    }
    return v;
}

Y_FORCE_INLINE i64 ReadAsI64(const TVal& v, EValKind k) noexcept {
    switch (k) {
        case EValKind::Int8: return v.I8;
        case EValKind::Int16: return v.I16;
        case EValKind::Int32: return v.I32;
        case EValKind::Int64: return v.I64;
        default: return 0;
    }
}

Y_FORCE_INLINE ui64 ReadAsU64(const TVal& v, EValKind k) noexcept {
    switch (k) {
        case EValKind::Uint8: return v.U8;
        case EValKind::Uint16: return v.U16;
        case EValKind::Uint32: return v.U32;
        case EValKind::Uint64: return v.U64;
        default: return 0;
    }
}

Y_FORCE_INLINE double ReadAsF64(const TVal& v, EValKind k) noexcept {
    switch (k) {
        case EValKind::Int8: return static_cast<double>(v.I8);
        case EValKind::Int16: return static_cast<double>(v.I16);
        case EValKind::Int32: return static_cast<double>(v.I32);
        case EValKind::Uint8: return static_cast<double>(v.U8);
        case EValKind::Uint16: return static_cast<double>(v.U16);
        case EValKind::Uint32: return static_cast<double>(v.U32);
        case EValKind::Float: return static_cast<double>(v.F32);
        case EValKind::Double: return v.F64;
        default: return 0.0;
    }
}

Y_FORCE_INLINE TVal WidenVal(const TVal& v, EValKind src, EValKind dst) noexcept {
    if (v.Null || src == dst) {
        return v;
    }
    TVal out;
    out.Null = false;
    switch (dst) {
        case EValKind::Int16: out.I16 = static_cast<i16>(ReadAsI64(v, src)); break;
        case EValKind::Int32: out.I32 = static_cast<i32>(ReadAsI64(v, src)); break;
        case EValKind::Int64: out.I64 = ReadAsI64(v, src); break;
        case EValKind::Uint16: out.U16 = static_cast<ui16>(ReadAsU64(v, src)); break;
        case EValKind::Uint32: out.U32 = static_cast<ui32>(ReadAsU64(v, src)); break;
        case EValKind::Uint64: out.U64 = ReadAsU64(v, src); break;
        case EValKind::Double: out.F64 = ReadAsF64(v, src); break;
        default: return v;
    }
    return out;
}

template <typename T, typename U>
Y_FORCE_INLINE T WrapArith(EArithOp op, T a, T b) noexcept {
    const U ua = static_cast<U>(a);
    const U ub = static_cast<U>(b);
    switch (op) {
        case EArithOp::Add: return static_cast<T>(ua + ub);
        case EArithOp::Sub: return static_cast<T>(ua - ub);
        case EArithOp::Mul: return static_cast<T>(ua * ub);
        default: return 0;
    }
}

template <typename T>
Y_FORCE_INLINE T FloatArith(EArithOp op, T a, T b) noexcept {
    switch (op) {
        case EArithOp::Add: return a + b;
        case EArithOp::Sub: return a - b;
        case EArithOp::Mul: return a * b;
        case EArithOp::Div: return a / b;
        default: return 0;
    }
}

struct TSimpleCmp {
    bool Active = false;
    bool RhsIsConst = false;
    std::optional<EArithOp> Arithmetic;
    ECmpOp Op = ECmpOp::Eq;
    EValKind Kind = EValKind::Int64;
    TBoundCol ColA{};
    TBoundCol ColB{};
    TConstVal Const{};
    std::string UnwrapErrorA;
    std::string UnwrapErrorB;

    template <typename T>
    Y_FORCE_INLINE bool EvalFixed(TSingleTuple probe, TSingleTuple build, T TConstVal::* field) const {
        const TSingleTuple tA = ColA.Side == ESide::Probe ? probe : build;
        if (IsColNull(tA, ColA)) {
            if (ColA.Required) {
                ThrowUnwrapError(UnwrapErrorA);
            }
            return false;
        }
        const T a = ReadUnaligned<T>(tA.PackedData + ColA.DataOffset);
        T b;
        if (RhsIsConst) {
            b = Const.*field;
        } else {
            const TSingleTuple tB = ColB.Side == ESide::Probe ? probe : build;
            if (IsColNull(tB, ColB)) {
                if (ColB.Required) {
                    ThrowUnwrapError(UnwrapErrorB);
                }
                return false;
            }
            b = ReadUnaligned<T>(tB.PackedData + ColB.DataOffset);
            if (Arithmetic) {
                if constexpr (std::is_floating_point_v<T>) {
                    b = FloatArith(*Arithmetic, b, Const.*field);
                } else {
                    using U = std::conditional_t<(sizeof(T) < sizeof(ui32)), ui32, std::make_unsigned_t<T>>;
                    b = WrapArith<T, U>(*Arithmetic, b, Const.*field);
                }
            }
        }
        return ApplyCmp(Op, a, b);
    }

    Y_FORCE_INLINE bool Eval(TSingleTuple probe, TSingleTuple build) const {
        switch (Kind) {
            case EValKind::Int8: return EvalFixed<i8>(probe, build, &TConstVal::I8);
            case EValKind::Uint8: return EvalFixed<ui8>(probe, build, &TConstVal::U8);
            case EValKind::Int16: return EvalFixed<i16>(probe, build, &TConstVal::I16);
            case EValKind::Uint16: return EvalFixed<ui16>(probe, build, &TConstVal::U16);
            case EValKind::Int32: return EvalFixed<i32>(probe, build, &TConstVal::I32);
            case EValKind::Uint32: return EvalFixed<ui32>(probe, build, &TConstVal::U32);
            case EValKind::Int64: return EvalFixed<i64>(probe, build, &TConstVal::I64);
            case EValKind::Uint64: return EvalFixed<ui64>(probe, build, &TConstVal::U64);
            case EValKind::Float: return EvalFixed<float>(probe, build, &TConstVal::F32);
            case EValKind::Double: return EvalFixed<double>(probe, build, &TConstVal::F64);
            default: return false;
        }
    }
};

struct TProgram {
    static constexpr size_t MaxStack = 64;
    static constexpr size_t MaxInstrs = 256;

    TVector<TInstr> Code;
    TVector<std::string> Strings;
    TVector<std::string> UnwrapErrors;
    TSimpleCmp Simple{};
    TSimpleCmp Second{};

    explicit operator bool() const noexcept {
        return !Code.empty();
    }

    void SwapSides() noexcept {
        for (auto& ins : Code) {
            if (ins.Op == EOp::LoadCol || ins.Op == EOp::ColExists) {
                ins.ColRef.Side = OtherSide(ins.ColRef.Side);
            }
        }
    }

    bool Bind(const TSides<TVector<TType*>>& columnTypes,
              const TSides<TVector<int>>& columnPermutation,
              const TSides<const NPackedTuple::TTupleLayout*>& layouts) {
        if (Code.empty()) {
            return false;
        }
        TSides<TVector<ui32>> invPerm;
        for (ESide side : EachSide) {
            const auto& types = columnTypes.SelectSide(side);
            const auto& perm = columnPermutation.SelectSide(side);
            auto& inv = invPerm.SelectSide(side);
            inv.resize(types.size());
            if (perm.empty()) {
                for (ui32 i = 0; i < types.size(); ++i) {
                    inv[i] = i;
                }
            } else {
                if (perm.size() != types.size()) {
                    return false;
                }
                for (ui32 packedIdx = 0; packedIdx < perm.size(); ++packedIdx) {
                    const int userIdx = perm[packedIdx];
                    if (userIdx < 0 || static_cast<size_t>(userIdx) >= types.size()) {
                        return false;
                    }
                    inv[static_cast<size_t>(userIdx)] = packedIdx;
                }
            }
        }

        for (auto& ins : Code) {
            if (ins.Op != EOp::LoadCol && ins.Op != EOp::ColExists) {
                continue;
            }
            const ESide side = ins.ColRef.Side;
            const auto* layout = layouts.SelectSide(side);
            const auto& types = columnTypes.SelectSide(side);
            if (!layout || layout->OrigColumns.size() != types.size()) {
                return false;
            }
            const auto& inv = invPerm.SelectSide(side);
            if (ins.ColRef.UserIdx >= inv.size()) {
                return false;
            }
            const ui32 packedIdx = inv[ins.ColRef.UserIdx];
            const TType* colType = types[packedIdx];
            bool isOptional = false;
            if (ins.Op == EOp::LoadCol) {
                EValKind k = EValKind::Bool;
                if (!UnpackSimpleDataType(colType, k, isOptional) || k != ins.Kind) {
                    return false;
                }
            } else {
                isOptional = colType->IsOptional();
                if (isOptional && static_cast<const TOptionalType*>(colType)->GetItemType()->IsOptional()) {
                    return false;
                }
            }

            const NPackedTuple::TColumnDesc* desc = nullptr;
            for (const auto& c : layout->Columns) {
                if (c.OriginalColumnIndex == packedIdx) {
                    desc = &c;
                    break;
                }
            }
            if (!desc) {
                return false;
            }

            ui32 dataOffset = desc->Offset;
            if (ins.Op == EOp::LoadCol) {
                if (ins.Kind == EValKind::String) {
                    if (desc->SizeType != NPackedTuple::EColumnSizeType::Variable ||
                        desc->DataSize < 1 + 2 * sizeof(ui32)) {
                        return false;
                    }
                } else {
                    if (desc->SizeType != NPackedTuple::EColumnSizeType::Fixed ||
                        desc->DataSize != ExpectedFixedSize(ins.Kind)) {
                        return false;
                    }
                }
                if (desc->FloatingPoint && desc->Role == NPackedTuple::EColumnRole::Key) {
                    bool found = false;
                    for (const auto& fo : layout->FloatOriginals) {
                        if (fo.KeyOffset == desc->Offset) {
                            dataOffset = fo.PayloadOffset;
                            found = true;
                            break;
                        }
                    }
                    if (!found) {
                        return false;
                    }
                }
            }

            ins.Bound = TBoundCol{
                .Side = side,
                .Nullable = isOptional,
                .Required = ins.Required,
                .BitmaskByte = layout->BitmaskOffset + desc->ColumnIndex / 8,
                .BitmaskMask = static_cast<ui8>(1u << (desc->ColumnIndex % 8)),
                .DataOffset = dataOffset,
                .DataSize = desc->DataSize,
                .UnwrapErrorIdx = ins.UnwrapErrorIdx,
            };
        }

        TryBuildSimpleCmp();
        return true;
    }

    Y_FORCE_INLINE bool Eval(TSingleTuple probe, TSingleTuple build) const {
        if (Y_LIKELY(Simple.Active)) {
            // At the root of a filter only TRUE passes. A NULL comparison
            // therefore rejects the pair just like FALSE, even under AND.
            return Simple.Eval(probe, build) && (!Second.Active || Second.Eval(probe, build));
        }
        return EvalProgram(probe, build);
    }

  private:
    void TryBuildSimpleCmp() {
        Simple = {};
        Second = {};
        size_t n = Code.size();
        if (n >= 2 && Code[n - 1].Op == EOp::Coalesce && Code[n - 2].Op == EOp::PushConst &&
            Code[n - 2].Kind == EValKind::Bool && !Code[n - 2].Const.Bool) {
            n -= 2;
        }
        if (n >= 7 && Code[n - 1].Op == EOp::And) {
            // Postfix bytecode: each supported comparison takes 3 or 5 instructions.
            const size_t split = Code[2].Op == EOp::Cmp ? 3 : 5;
            const auto first = MatchSimpleCmp(Code.data(), split, UnwrapErrors);
            const auto second = MatchSimpleCmp(Code.data() + split, n - 1 - split, UnwrapErrors);
            if (first.Active && second.Active) {
                Simple = first;
                Second = second;
            }
        } else {
            Simple = MatchSimpleCmp(Code.data(), n, UnwrapErrors);
        }
    }

    static void FillUnwrapError(TSimpleCmp& result, const TBoundCol& col, bool first,
                                const TVector<std::string>& unwrapErrors) {
        if (!col.Required) {
            return;
        }
        const std::string& error = col.UnwrapErrorIdx < unwrapErrors.size()
            ? unwrapErrors[col.UnwrapErrorIdx]
            : std::string("Failed to unwrap empty optional");
        if (first) {
            result.UnwrapErrorA = error;
        } else {
            result.UnwrapErrorB = error;
        }
    }

    static TSimpleCmp MatchSimpleCmp(const TInstr* code, size_t n, const TVector<std::string>& unwrapErrors) {
        TSimpleCmp result;
        if ((n != 3 && n != 5) || code[n - 1].Op != EOp::Cmp || !IsFixedNumeric(code[n - 1].Kind)) {
            return result;
        }
        const ECmpOp op = static_cast<ECmpOp>(code[n - 1].SubOp);
        const EValKind kind = code[n - 1].Kind;

        if (n == 3) {
            const auto& i0 = code[0];
            const auto& i1 = code[1];
            if (i0.Op == EOp::LoadCol && i1.Op == EOp::LoadCol && i0.Kind == kind && i1.Kind == kind) {
                result.Active = true;
                result.Op = op;
                result.Kind = kind;
                result.ColA = i0.Bound;
                result.ColB = i1.Bound;
                FillUnwrapError(result, i0.Bound, true, unwrapErrors);
                FillUnwrapError(result, i1.Bound, false, unwrapErrors);
                return result;
            }
            if (i0.Op == EOp::LoadCol && i1.Op == EOp::PushConst && i0.Kind == kind && i1.Kind == kind) {
                result.Active = true;
                result.RhsIsConst = true;
                result.Op = op;
                result.Kind = kind;
                result.ColA = i0.Bound;
                result.Const = i1.Const;
                FillUnwrapError(result, i0.Bound, true, unwrapErrors);
                return result;
            }
            if (i0.Op == EOp::PushConst && i1.Op == EOp::LoadCol && i0.Kind == kind && i1.Kind == kind) {
                result.Active = true;
                result.RhsIsConst = true;
                result.Op = FlipCmp(op);
                result.Kind = kind;
                result.ColA = i1.Bound;
                result.Const = i0.Const;
                FillUnwrapError(result, i1.Bound, true, unwrapErrors);
                return result;
            }
        } else if (n == 5) {
            // Normalize to column CMP (column OP constant). Never reassociate
            // arithmetic across the comparison (rounding and overflow matter).
            const bool flip = code[3].Op == EOp::LoadCol;
            const auto& plain = code[flip ? 3 : 0];
            const TInstr* expr = code + (flip ? 0 : 1);
            if (plain.Op != EOp::LoadCol || plain.Kind != kind ||
                expr[2].Op != EOp::Arith || expr[2].Kind != kind) {
                return result;
            }
            const auto arithmetic = static_cast<EArithOp>(expr[2].SubOp);
            if (arithmetic != EArithOp::Add && arithmetic != EArithOp::Sub && arithmetic != EArithOp::Mul) {
                return result;
            }
            const bool constFirst = expr[0].Op == EOp::PushConst;
            const auto& col = expr[constFirst ? 1 : 0];
            const auto& literal = expr[constFirst ? 0 : 1];
            if (col.Op != EOp::LoadCol || literal.Op != EOp::PushConst ||
                col.Kind != kind || literal.Kind != kind || (constFirst && arithmetic == EArithOp::Sub)) {
                return result;
            }
            result.Active = true;
            result.Arithmetic = arithmetic;
            result.Op = flip ? FlipCmp(op) : op;
            result.Kind = kind;
            result.ColA = plain.Bound;
            result.ColB = col.Bound;
            result.Const = literal.Const;
            FillUnwrapError(result, plain.Bound, true, unwrapErrors);
            FillUnwrapError(result, col.Bound, false, unwrapErrors);
        }
        return result;
    }

    bool EvalProgram(TSingleTuple probe, TSingleTuple build) const {
        TVal stack[MaxStack];
        size_t sp = 0;

        for (const auto& ins : Code) {
            switch (ins.Op) {
                case EOp::LoadCol: {
                    const TSingleTuple t = ins.Bound.Side == ESide::Probe ? probe : build;
                    stack[sp] = LoadBoundCol(t, ins.Kind, ins.Bound);
                    if (ins.Bound.Required && stack[sp].Null) {
                        ThrowUnwrapError(ins.Bound.UnwrapErrorIdx < UnwrapErrors.size()
                                             ? UnwrapErrors[ins.Bound.UnwrapErrorIdx]
                                             : std::string_view("Failed to unwrap empty optional"));
                    }
                    ++sp;
                    break;
                }
                case EOp::ColExists: {
                    const TSingleTuple t = ins.Bound.Side == ESide::Probe ? probe : build;
                    TVal v;
                    v.Null = false;
                    v.Bool = !IsColNull(t, ins.Bound);
                    stack[sp++] = v;
                    break;
                }
                case EOp::PushConst: {
                    TVal v;
                    v.Null = false;
                    switch (ins.Kind) {
                        case EValKind::Bool: v.Bool = ins.Const.Bool; break;
                        case EValKind::Int8: v.I8 = ins.Const.I8; break;
                        case EValKind::Uint8: v.U8 = ins.Const.U8; break;
                        case EValKind::Int16: v.I16 = ins.Const.I16; break;
                        case EValKind::Uint16: v.U16 = ins.Const.U16; break;
                        case EValKind::Int32: v.I32 = ins.Const.I32; break;
                        case EValKind::Uint32: v.U32 = ins.Const.U32; break;
                        case EValKind::Int64: v.I64 = ins.Const.I64; break;
                        case EValKind::Uint64: v.U64 = ins.Const.U64; break;
                        case EValKind::Float: v.F32 = ins.Const.F32; break;
                        case EValKind::Double: v.F64 = ins.Const.F64; break;
                        case EValKind::String: v.Str = {Strings[ins.Const.StrIdx], {}}; break;
                    }
                    stack[sp++] = v;
                    break;
                }
                case EOp::PushNull: {
                    stack[sp++] = TVal{};
                    break;
                }
                case EOp::Widen: {
                    stack[sp - 1] = WidenVal(stack[sp - 1], ins.SrcKind, ins.Kind);
                    break;
                }
                case EOp::Cmp: {
                    const TVal b = stack[--sp];
                    const TVal a = stack[--sp];
                    TVal r;
                    if (a.Null || b.Null) {
                        r.Null = true;
                    } else {
                        r.Null = false;
                        const ECmpOp op = static_cast<ECmpOp>(ins.SubOp);
                        switch (ins.Kind) {
                            case EValKind::Bool: r.Bool = ApplyCmp(op, static_cast<ui8>(a.Bool), static_cast<ui8>(b.Bool)); break;
                            case EValKind::Int8: r.Bool = ApplyCmp(op, a.I8, b.I8); break;
                            case EValKind::Uint8: r.Bool = ApplyCmp(op, a.U8, b.U8); break;
                            case EValKind::Int16: r.Bool = ApplyCmp(op, a.I16, b.I16); break;
                            case EValKind::Uint16: r.Bool = ApplyCmp(op, a.U16, b.U16); break;
                            case EValKind::Int32: r.Bool = ApplyCmp(op, a.I32, b.I32); break;
                            case EValKind::Uint32: r.Bool = ApplyCmp(op, a.U32, b.U32); break;
                            case EValKind::Int64: r.Bool = ApplyCmp(op, a.I64, b.I64); break;
                            case EValKind::Uint64: r.Bool = ApplyCmp(op, a.U64, b.U64); break;
                            case EValKind::Float: r.Bool = ApplyCmp(op, a.F32, b.F32); break;
                            case EValKind::Double: r.Bool = ApplyCmp(op, a.F64, b.F64); break;
                            case EValKind::String: r.Bool = ApplyCmp(op, CompareSegStr(a.Str, b.Str), 0); break;
                        }
                    }
                    stack[sp++] = r;
                    break;
                }
                case EOp::CmpSU: {
                    const TVal b = stack[--sp];
                    const TVal a = stack[--sp];
                    TVal r;
                    if (!a.Null && !b.Null) {
                        r.Null = false;
                        r.Bool = ApplyCmpSU(static_cast<ECmpOp>(ins.SubOp), a.I64, b.U64);
                    }
                    stack[sp++] = r;
                    break;
                }
                case EOp::CmpUS: {
                    const TVal b = stack[--sp];
                    const TVal a = stack[--sp];
                    TVal r;
                    if (!a.Null && !b.Null) {
                        r.Null = false;
                        r.Bool = ApplyCmpSU(FlipCmp(static_cast<ECmpOp>(ins.SubOp)), b.I64, a.U64);
                    }
                    stack[sp++] = r;
                    break;
                }
                case EOp::Arith: {
                    const EArithOp op = static_cast<EArithOp>(ins.SubOp);
                    if (op == EArithOp::Neg) {
                        TVal& a = stack[sp - 1];
                        if (!a.Null) {
                            switch (ins.Kind) {
                                case EValKind::Int8: a.I8 = static_cast<i8>(-static_cast<ui8>(a.I8)); break;
                                case EValKind::Int16: a.I16 = static_cast<i16>(-static_cast<ui16>(a.I16)); break;
                                case EValKind::Int32: a.I32 = static_cast<i32>(-static_cast<ui32>(a.I32)); break;
                                case EValKind::Int64: a.I64 = static_cast<i64>(-static_cast<ui64>(a.I64)); break;
                                case EValKind::Float: a.F32 = -a.F32; break;
                                case EValKind::Double: a.F64 = -a.F64; break;
                                default: break;
                            }
                        }
                        break;
                    }
                    const TVal b = stack[--sp];
                    const TVal a = stack[--sp];
                    TVal r;
                    if (!a.Null && !b.Null) {
                        r.Null = false;
                        switch (ins.Kind) {
                            case EValKind::Int8: r.I8 = WrapArith<i8, ui8>(op, a.I8, b.I8); break;
                            case EValKind::Uint8: r.U8 = WrapArith<ui8, ui8>(op, a.U8, b.U8); break;
                            case EValKind::Int16: r.I16 = WrapArith<i16, ui16>(op, a.I16, b.I16); break;
                            case EValKind::Uint16: r.U16 = WrapArith<ui16, ui16>(op, a.U16, b.U16); break;
                            case EValKind::Int32: r.I32 = WrapArith<i32, ui32>(op, a.I32, b.I32); break;
                            case EValKind::Uint32: r.U32 = WrapArith<ui32, ui32>(op, a.U32, b.U32); break;
                            case EValKind::Int64: r.I64 = WrapArith<i64, ui64>(op, a.I64, b.I64); break;
                            case EValKind::Uint64: r.U64 = WrapArith<ui64, ui64>(op, a.U64, b.U64); break;
                            case EValKind::Float: r.F32 = FloatArith<float>(op, a.F32, b.F32); break;
                            case EValKind::Double: r.F64 = FloatArith<double>(op, a.F64, b.F64); break;
                            default: r.Null = true; break;
                        }
                    }
                    stack[sp++] = r;
                    break;
                }
                case EOp::And: {
                    const TVal b = stack[--sp];
                    const TVal a = stack[--sp];
                    TVal r;
                    if ((!a.Null && !a.Bool) || (!b.Null && !b.Bool)) {
                        r.Null = false;
                        r.Bool = false;
                    } else if (!a.Null && !b.Null) {
                        r.Null = false;
                        r.Bool = true;
                    }
                    stack[sp++] = r;
                    break;
                }
                case EOp::Or: {
                    const TVal b = stack[--sp];
                    const TVal a = stack[--sp];
                    TVal r;
                    if ((!a.Null && a.Bool) || (!b.Null && b.Bool)) {
                        r.Null = false;
                        r.Bool = true;
                    } else if (!a.Null && !b.Null) {
                        r.Null = false;
                        r.Bool = false;
                    }
                    stack[sp++] = r;
                    break;
                }
                case EOp::Xor: {
                    const TVal b = stack[--sp];
                    const TVal a = stack[--sp];
                    TVal r;
                    if (!a.Null && !b.Null) {
                        r.Null = false;
                        r.Bool = a.Bool != b.Bool;
                    }
                    stack[sp++] = r;
                    break;
                }
                case EOp::Not: {
                    TVal& a = stack[sp - 1];
                    if (!a.Null) {
                        a.Bool = !a.Bool;
                    }
                    break;
                }
                case EOp::Coalesce: {
                    const TVal b = stack[--sp];
                    const TVal a = stack[--sp];
                    stack[sp++] = a.Null ? b : a;
                    break;
                }
                case EOp::Exists: {
                    TVal& a = stack[sp - 1];
                    a.Bool = !a.Null;
                    a.Null = false;
                    break;
                }
                case EOp::Unwrap: {
                    if (stack[sp - 1].Null) {
                        ThrowUnwrapError(ins.UnwrapErrorIdx < UnwrapErrors.size()
                                             ? UnwrapErrors[ins.UnwrapErrorIdx]
                                             : std::string_view("Failed to unwrap empty optional"));
                    }
                    break;
                }
            }
        }
        return sp == 1 && !stack[0].Null && stack[0].Bool;
    }
};

class TCompiler {
  public:
    static TProgram TryCompile(TRuntimeNode root, const THashMap<const TNode*, TColRef>& argMap) {
        TCompiler compiler(argMap);
        EValKind rootKind = EValKind::Bool;
        if (!compiler.CompileNode(root, rootKind, 0) || rootKind != EValKind::Bool) {
            return {};
        }
        if (compiler.Prog_.Code.size() > TProgram::MaxInstrs || compiler.MaxDepth_ > TProgram::MaxStack) {
            return {};
        }
        return std::move(compiler.Prog_);
    }

  private:
    explicit TCompiler(const THashMap<const TNode*, TColRef>& argMap)
        : ArgMap_(argMap)
    {}

    bool Emit(const TInstr& ins, size_t stackDelta) {
        if (Prog_.Code.size() >= TProgram::MaxInstrs) {
            return false;
        }
        Prog_.Code.push_back(ins);
        CurDepth_ = static_cast<size_t>(static_cast<ssize_t>(CurDepth_) + static_cast<ssize_t>(stackDelta));
        if (CurDepth_ > MaxDepth_) {
            MaxDepth_ = CurDepth_;
        }
        return MaxDepth_ <= TProgram::MaxStack;
    }

    static bool CanWidenLosslessly(EValKind src, EValKind dst) noexcept {
        if (src == dst) {
            return true;
        }
        if (IsSignedInt(src) && IsSignedInt(dst)) {
            return ExpectedFixedSize(src) < ExpectedFixedSize(dst);
        }
        if (IsUnsignedInt(src) && IsUnsignedInt(dst)) {
            return ExpectedFixedSize(src) < ExpectedFixedSize(dst);
        }
        if (dst == EValKind::Double) {
            return src == EValKind::Float ||
                   src == EValKind::Int8 || src == EValKind::Int16 || src == EValKind::Int32 ||
                   src == EValKind::Uint8 || src == EValKind::Uint16 || src == EValKind::Uint32;
        }
        return false;
    }

    static std::optional<ECmpOp> ParseCmpOp(std::string_view name) noexcept {
        if (name == "Equals") return ECmpOp::Eq;
        if (name == "NotEquals") return ECmpOp::Ne;
        if (name == "Less") return ECmpOp::Lt;
        if (name == "LessOrEqual") return ECmpOp::Le;
        if (name == "Greater") return ECmpOp::Gt;
        if (name == "GreaterOrEqual") return ECmpOp::Ge;
        return std::nullopt;
    }

    static std::optional<EArithOp> ParseBinaryArithOp(std::string_view name) noexcept {
        if (name == "Add") return EArithOp::Add;
        if (name == "Sub") return EArithOp::Sub;
        if (name == "Mul") return EArithOp::Mul;
        if (name == "Div") return EArithOp::Div;
        return std::nullopt;
    }

    bool EmitDataLiteral(const TDataLiteral* lit, EValKind& outKind) {
        const auto slot = lit->GetType()->GetDataSlot();
        if (!slot) {
            return false;
        }
        const auto k = SlotToKind(*slot);
        if (!k) {
            return false;
        }
        outKind = *k;
        TInstr ins;
        ins.Op = EOp::PushConst;
        ins.Kind = outKind;
        const NUdf::TUnboxedValuePod val = lit->AsValue();
        switch (outKind) {
            case EValKind::Bool: ins.Const.Bool = val.Get<bool>(); break;
            case EValKind::Int8: ins.Const.I8 = val.Get<i8>(); break;
            case EValKind::Uint8: ins.Const.U8 = val.Get<ui8>(); break;
            case EValKind::Int16: ins.Const.I16 = val.Get<i16>(); break;
            case EValKind::Uint16: ins.Const.U16 = val.Get<ui16>(); break;
            case EValKind::Int32: ins.Const.I32 = val.Get<i32>(); break;
            case EValKind::Uint32: ins.Const.U32 = val.Get<ui32>(); break;
            case EValKind::Int64: ins.Const.I64 = val.Get<i64>(); break;
            case EValKind::Uint64: ins.Const.U64 = val.Get<ui64>(); break;
            case EValKind::Float: ins.Const.F32 = val.Get<float>(); break;
            case EValKind::Double: ins.Const.F64 = val.Get<double>(); break;
            case EValKind::String: {
                const auto ref = val.AsStringRef();
                ins.Const.StrIdx = static_cast<ui32>(Prog_.Strings.size());
                Prog_.Strings.emplace_back(ref.Data(), ref.Size());
                break;
            }
        }
        return Emit(ins, 1);
    }

    bool CompileNode(TRuntimeNode node, EValKind& outKind, size_t depth) {
        if (depth > 32) {
            return false;
        }
        if (const auto it = ArgMap_.find(node.GetNode()); it != ArgMap_.end()) {
            bool isOpt = false;
            if (!UnpackSimpleDataType(node.GetStaticType(), outKind, isOpt)) {
                return false;
            }
            TInstr ins;
            ins.Op = EOp::LoadCol;
            ins.Kind = outKind;
            ins.ColRef = it->second;
            return Emit(ins, 1);
        }

        if (node.IsImmediate()) {
            if (node.GetNode()->GetType()->IsData()) {
                return EmitDataLiteral(AS_VALUE(TDataLiteral, node), outKind);
            }
            if (node.GetNode()->GetType()->IsOptional()) {
                const auto* opt = AS_VALUE(TOptionalLiteral, node);
                bool isOpt = false;
                if (!UnpackSimpleDataType(node.GetStaticType(), outKind, isOpt)) {
                    return false;
                }
                if (opt->HasItem()) {
                    return CompileNode(opt->GetItem(), outKind, depth + 1);
                }
                TInstr ins;
                ins.Op = EOp::PushNull;
                ins.Kind = outKind;
                return Emit(ins, 1);
            }
            return false;
        }

        if (!node.GetNode()->GetType()->IsCallable()) {
            return false;
        }
        const auto* call = static_cast<const TCallable*>(node.GetNode());
        std::string_view name = call->GetType()->GetName();
        ui32 argStart = 0;
        if (name == "Invoke") {
            if (call->GetInputsCount() < 2 || !call->GetInput(0).IsImmediate() ||
                !call->GetInput(0).GetNode()->GetType()->IsData()) {
                return false;
            }
            const auto* nameLit = AS_VALUE(TDataLiteral, call->GetInput(0));
            const auto nameSlot = nameLit->GetType()->GetDataSlot();
            if (!nameSlot || (*nameSlot != NUdf::EDataSlot::String && *nameSlot != NUdf::EDataSlot::Utf8)) {
                return false;
            }
            name = nameLit->AsValue().AsStringRef();
            argStart = 1;
        }
        const ui32 argc = call->GetInputsCount() - argStart;

        if (name == "Just" && argc == 1) {
            if (call->GetInput(argStart).GetStaticType()->IsOptional()) {
                return false;
            }
            return CompileNode(call->GetInput(argStart), outKind, depth + 1);
        }

        if (name == "Unwrap" && argc == 5) {
            return CompileUnwrap(*call, argStart, outKind, depth);
        }

        if (name == "Exists" && argc == 1) {
            const TRuntimeNode arg = call->GetInput(argStart);
            if (const auto it = ArgMap_.find(arg.GetNode()); it != ArgMap_.end()) {
                TInstr ins;
                ins.Op = EOp::ColExists;
                ins.Kind = EValKind::Bool;
                ins.ColRef = it->second;
                outKind = EValKind::Bool;
                return Emit(ins, 1);
            }
            EValKind argKind = EValKind::Bool;
            if (!CompileNode(arg, argKind, depth + 1)) {
                return false;
            }
            outKind = EValKind::Bool;
            return Emit(TInstr{.Op = EOp::Exists, .Kind = EValKind::Bool}, 0);
        }

        if (name == "Coalesce" && argc == 2) {
            EValKind k0 = EValKind::Bool;
            EValKind k1 = EValKind::Bool;
            if (!CompileNode(call->GetInput(argStart), k0, depth + 1)) {
                return false;
            }
            if (!CompileNode(call->GetInput(argStart + 1), k1, depth + 1)) {
                return false;
            }
            if (k0 != k1) {
                return false;
            }
            outKind = k0;
            return Emit(TInstr{.Op = EOp::Coalesce, .Kind = outKind}, static_cast<size_t>(-1));
        }

        if (name == "Not" && argc == 1) {
            EValKind k0 = EValKind::Bool;
            if (!CompileNode(call->GetInput(argStart), k0, depth + 1) || k0 != EValKind::Bool) {
                return false;
            }
            outKind = EValKind::Bool;
            return Emit(TInstr{.Op = EOp::Not, .Kind = EValKind::Bool}, 0);
        }

        if ((name == "And" || name == "Or" || name == "Xor") && argc == 2) {
            EValKind k0 = EValKind::Bool;
            EValKind k1 = EValKind::Bool;
            if (!CompileNode(call->GetInput(argStart), k0, depth + 1) || k0 != EValKind::Bool) {
                return false;
            }
            if (!CompileNode(call->GetInput(argStart + 1), k1, depth + 1) || k1 != EValKind::Bool) {
                return false;
            }
            outKind = EValKind::Bool;
            const EOp op = name == "And" ? EOp::And : (name == "Or" ? EOp::Or : EOp::Xor);
            return Emit(TInstr{.Op = op, .Kind = EValKind::Bool}, static_cast<size_t>(-1));
        }

        if (const auto cmpOp = ParseCmpOp(name); cmpOp && argc == 2) {
            EValKind k0 = EValKind::Bool;
            EValKind k1 = EValKind::Bool;
            if (!CompileNode(call->GetInput(argStart), k0, depth + 1)) {
                return false;
            }
            const size_t afterLhs = Prog_.Code.size();
            if (!CompileNode(call->GetInput(argStart + 1), k1, depth + 1)) {
                return false;
            }
            outKind = EValKind::Bool;
            if (k0 == k1) {
                return Emit(TInstr{.Op = EOp::Cmp, .Kind = k0, .SubOp = static_cast<ui8>(*cmpOp)}, static_cast<size_t>(-1));
            }
            if (IsSignedInt(k0) && IsSignedInt(k1)) {
                if (k0 != EValKind::Int64) {
                    Prog_.Code.insert(Prog_.Code.begin() + afterLhs, TInstr{.Op = EOp::Widen, .Kind = EValKind::Int64, .SrcKind = k0});
                }
                if (k1 != EValKind::Int64 && !Emit(TInstr{.Op = EOp::Widen, .Kind = EValKind::Int64, .SrcKind = k1}, 0)) {
                    return false;
                }
                return Emit(TInstr{.Op = EOp::Cmp, .Kind = EValKind::Int64, .SubOp = static_cast<ui8>(*cmpOp)}, static_cast<size_t>(-1));
            }
            if (IsUnsignedInt(k0) && IsUnsignedInt(k1)) {
                if (k0 != EValKind::Uint64) {
                    Prog_.Code.insert(Prog_.Code.begin() + afterLhs, TInstr{.Op = EOp::Widen, .Kind = EValKind::Uint64, .SrcKind = k0});
                }
                if (k1 != EValKind::Uint64 && !Emit(TInstr{.Op = EOp::Widen, .Kind = EValKind::Uint64, .SrcKind = k1}, 0)) {
                    return false;
                }
                return Emit(TInstr{.Op = EOp::Cmp, .Kind = EValKind::Uint64, .SubOp = static_cast<ui8>(*cmpOp)}, static_cast<size_t>(-1));
            }
            if (IsSignedInt(k0) && IsUnsignedInt(k1)) {
                if (k0 != EValKind::Int64) {
                    Prog_.Code.insert(Prog_.Code.begin() + afterLhs, TInstr{.Op = EOp::Widen, .Kind = EValKind::Int64, .SrcKind = k0});
                }
                if (k1 != EValKind::Uint64 && !Emit(TInstr{.Op = EOp::Widen, .Kind = EValKind::Uint64, .SrcKind = k1}, 0)) {
                    return false;
                }
                return Emit(TInstr{.Op = EOp::CmpSU, .Kind = EValKind::Bool, .SubOp = static_cast<ui8>(*cmpOp)}, static_cast<size_t>(-1));
            }
            if (IsUnsignedInt(k0) && IsSignedInt(k1)) {
                if (k0 != EValKind::Uint64) {
                    Prog_.Code.insert(Prog_.Code.begin() + afterLhs, TInstr{.Op = EOp::Widen, .Kind = EValKind::Uint64, .SrcKind = k0});
                }
                if (k1 != EValKind::Int64 && !Emit(TInstr{.Op = EOp::Widen, .Kind = EValKind::Int64, .SrcKind = k1}, 0)) {
                    return false;
                }
                return Emit(TInstr{.Op = EOp::CmpUS, .Kind = EValKind::Bool, .SubOp = static_cast<ui8>(*cmpOp)}, static_cast<size_t>(-1));
            }
            if (CanWidenLosslessly(k0, EValKind::Double) && CanWidenLosslessly(k1, EValKind::Double)) {
                if (k0 != EValKind::Double) {
                    Prog_.Code.insert(Prog_.Code.begin() + afterLhs, TInstr{.Op = EOp::Widen, .Kind = EValKind::Double, .SrcKind = k0});
                }
                if (k1 != EValKind::Double && !Emit(TInstr{.Op = EOp::Widen, .Kind = EValKind::Double, .SrcKind = k1}, 0)) {
                    return false;
                }
                return Emit(TInstr{.Op = EOp::Cmp, .Kind = EValKind::Double, .SubOp = static_cast<ui8>(*cmpOp)}, static_cast<size_t>(-1));
            }
            return false;
        }

        if (name == "Minus" && argc == 1) {
            bool isOpt = false;
            EValKind resKind = EValKind::Bool;
            if (!UnpackSimpleDataType(node.GetStaticType(), resKind, isOpt) ||
                (!IsSignedInt(resKind) && !IsFloatKind(resKind))) {
                return false;
            }
            EValKind k0 = EValKind::Bool;
            if (!CompileNode(call->GetInput(argStart), k0, depth + 1) || k0 != resKind) {
                return false;
            }
            outKind = resKind;
            return Emit(TInstr{.Op = EOp::Arith, .Kind = resKind, .SubOp = static_cast<ui8>(EArithOp::Neg)}, 0);
        }

        if (const auto arithOp = ParseBinaryArithOp(name); arithOp && argc == 2) {
            bool isOpt = false;
            EValKind resKind = EValKind::Bool;
            if (!UnpackSimpleDataType(node.GetStaticType(), resKind, isOpt) || !IsFixedNumeric(resKind)) {
                return false;
            }
            if (*arithOp == EArithOp::Div && !IsFloatKind(resKind)) {
                return false;
            }
            EValKind k0 = EValKind::Bool;
            EValKind k1 = EValKind::Bool;
            if (!CompileNode(call->GetInput(argStart), k0, depth + 1) || !CanWidenLosslessly(k0, resKind)) {
                return false;
            }
            if (k0 != resKind && !Emit(TInstr{.Op = EOp::Widen, .Kind = resKind, .SrcKind = k0}, 0)) {
                return false;
            }
            if (!CompileNode(call->GetInput(argStart + 1), k1, depth + 1) || !CanWidenLosslessly(k1, resKind)) {
                return false;
            }
            if (k1 != resKind && !Emit(TInstr{.Op = EOp::Widen, .Kind = resKind, .SrcKind = k1}, 0)) {
                return false;
            }
            outKind = resKind;
            return Emit(TInstr{.Op = EOp::Arith, .Kind = resKind, .SubOp = static_cast<ui8>(*arithOp)}, static_cast<size_t>(-1));
        }

        return false;
    }

    bool ReadImmediateString(TRuntimeNode node, NUdf::TStringRef& out) const {
        if (!node.IsImmediate() || !node.GetNode()->GetType()->IsData()) {
            return false;
        }
        const auto* lit = AS_VALUE(TDataLiteral, node);
        const auto slot = lit->GetType()->GetDataSlot();
        if (!slot || (*slot != NUdf::EDataSlot::String && *slot != NUdf::EDataSlot::Utf8)) {
            return false;
        }
        out = lit->AsValue().AsStringRef();
        return true;
    }

    bool CompileUnwrap(const TCallable& call, ui32 argStart, EValKind& outKind, size_t depth) {
        const TRuntimeNode optional = call.GetInput(argStart);
        if (!optional.GetStaticType()->IsOptional()) {
            return false;
        }

        NUdf::TStringRef message;
        NUdf::TStringRef file;
        if (!ReadImmediateString(call.GetInput(argStart + 1), message) ||
            !ReadImmediateString(call.GetInput(argStart + 2), file)) {
            return false;
        }
        const TRuntimeNode rowNode = call.GetInput(argStart + 3);
        const TRuntimeNode columnNode = call.GetInput(argStart + 4);
        if (!rowNode.IsImmediate() || !columnNode.IsImmediate() ||
            !rowNode.GetNode()->GetType()->IsData() || !columnNode.GetNode()->GetType()->IsData()) {
            return false;
        }
        const auto* rowLit = AS_VALUE(TDataLiteral, rowNode);
        const auto* columnLit = AS_VALUE(TDataLiteral, columnNode);
        const auto rowSlot = rowLit->GetType()->GetDataSlot();
        const auto columnSlot = columnLit->GetType()->GetDataSlot();
        if (!rowSlot || *rowSlot != NUdf::EDataSlot::Uint32 ||
            !columnSlot || *columnSlot != NUdf::EDataSlot::Uint32) {
            return false;
        }

        TStringBuilder error;
        error << NUdf::TSourcePosition(rowLit->AsValue().Get<ui32>(), columnLit->AsValue().Get<ui32>(), file)
              << " Failed to unwrap empty optional";
        if (message.Size() > 0) {
            error << ":\n\n" << TStringBuf(message) << "\n\n";
        }
        const ui32 errorIdx = static_cast<ui32>(Prog_.UnwrapErrors.size());
        Prog_.UnwrapErrors.emplace_back(TString(error));

        const size_t before = Prog_.Code.size();
        if (!CompileNode(optional, outKind, depth + 1)) {
            return false;
        }
        if (Prog_.Code.size() == before + 1 && Prog_.Code.back().Op == EOp::LoadCol) {
            Prog_.Code.back().Required = true;
            Prog_.Code.back().UnwrapErrorIdx = errorIdx;
            return true;
        }
        return Emit(TInstr{.Op = EOp::Unwrap, .Kind = outKind, .UnwrapErrorIdx = errorIdx}, 0);
    }

    const THashMap<const TNode*, TColRef>& ArgMap_;
    TProgram Prog_;
    size_t CurDepth_ = 0;
    size_t MaxDepth_ = 0;
};

}

struct TJoinFilters {
    TSides<TComputationExternalNodePtrVector> Args;
    TSides<IComputationNode*> OneSide{};
    IComputationNode* BothSides = nullptr;
    TSides<NNativeJoinFilter::TProgram> NativeOneSide{};
    NNativeJoinFilter::TProgram NativeBothSides{};

    explicit operator bool() const {
        return OneSide.Probe || OneSide.Build || BothSides;
    }

    void SwapSides() {
        std::swap(Args.Build, Args.Probe);
        std::swap(OneSide.Build, OneSide.Probe);
        std::swap(NativeOneSide.Build, NativeOneSide.Probe);
        NativeOneSide.Probe.SwapSides();
        NativeOneSide.Build.SwapSides();
        NativeBothSides.SwapSides();
    }

    void RegisterDependencies(const std::function<void(IComputationNode*)>& dependsOn,
                              const std::function<void(IComputationExternalNode*)>& own) const {
        for (ESide side : EachSide) {
            for (IComputationExternalNode* arg : Args.SelectSide(side)) {
                own(arg);
            }
            if (IComputationNode* body = OneSide.SelectSide(side)) {
                dependsOn(body);
            }
        }
        if (BothSides) {
            dependsOn(BothSides);
        }
    }
};

inline constexpr ui32 JoinFilterInputs = 5;

inline TJoinFilters ParseJoinFilters(const TComputationNodeFactoryContext& ctx, TCallable& callable, ui32 firstInput) {
    if (callable.GetInputsCount() == firstInput) {
        return {};
    }
    MKQL_ENSURE(callable.GetInputsCount() == firstInput + JoinFilterInputs,
                "Expected " << firstInput << " or " << firstInput + JoinFilterInputs << " args, got "
                            << callable.GetInputsCount());

    THashMap<const TNode*, NNativeJoinFilter::TColRef> argMap;
    const auto locateArgs = [&](ui32 input, ESide side, TComputationExternalNodePtrVector& args) {
        const auto* tuple = AS_VALUE(TTupleLiteral, callable.GetInput(input));
        args.reserve(tuple->GetValuesCount());
        for (ui32 i = 0; i < tuple->GetValuesCount(); ++i) {
            TNode* rawNode = tuple->GetValue(i).GetNode();
            auto* arg = dynamic_cast<IComputationExternalNode*>(LocateNode(ctx.NodeLocator, *rawNode));
            MKQL_ENSURE(arg, "Expected an external node as a join filter argument");
            args.push_back(arg);
            argMap.emplace(rawNode, NNativeJoinFilter::TColRef{.Side = side, .UserIdx = i});
        }
    };
    const auto locateBody = [&](ui32 input, NNativeJoinFilter::TProgram& nativeOut) -> IComputationNode* {
        const auto* tuple = AS_VALUE(TTupleLiteral, callable.GetInput(input));
        MKQL_ENSURE(tuple->GetValuesCount() <= 1, "Expected at most one join filter body per predicate");
        if (tuple->GetValuesCount() == 0) {
            return nullptr;
        }
        const TRuntimeNode bodyNode = tuple->GetValue(0);
        nativeOut = NNativeJoinFilter::TCompiler::TryCompile(bodyNode, argMap);
        return LocateNode(ctx.NodeLocator, *bodyNode.GetNode());
    };

    TJoinFilters filters;
    locateArgs(firstInput + 0, ESide::Probe, filters.Args.Probe);
    locateArgs(firstInput + 1, ESide::Build, filters.Args.Build);
    filters.OneSide.Probe = locateBody(firstInput + 2, filters.NativeOneSide.Probe);
    filters.OneSide.Build = locateBody(firstInput + 3, filters.NativeOneSide.Build);
    filters.BothSides = locateBody(firstInput + 4, filters.NativeBothSides);
    return filters;
}

class TPackedTuplePairFilter {
  public:
    static std::optional<TPackedTuplePairFilter> TryCreate(
        TComputationContext& ctx, const TJoinFilters& filters,
        const TSides<TVector<TType*>>& columnTypes,
        const TSides<TVector<ui32>>& keyColumns,
        const TSides<TVector<int>>& columnPermutation,
        const TSides<const NPackedTuple::TTupleLayout*>& tupleLayouts = {}) {
        if (!filters) {
            return std::nullopt;
        }
        return TPackedTuplePairFilter(ctx, filters, columnTypes, keyColumns, columnPermutation, tupleLayouts);
    }

    TPackedTuplePairFilter(TComputationContext& ctx, const TJoinFilters& filters,
                           const TSides<TVector<TType*>>& columnTypes, const TSides<TVector<ui32>>& keyColumns,
                           const TSides<TVector<int>>& columnPermutation,
                           const TSides<const NPackedTuple::TTupleLayout*>& tupleLayouts = {})
        : Ctx_(&ctx)
        , Filters_(filters)
    {
        for (ESide side : EachSide) {
            const auto& types = columnTypes.SelectSide(side);
            const size_t args = Filters_.Args.SelectSide(side).size();
            if (args != 0) {
                MKQL_ENSURE(args == types.size(), "Join filter takes " << args << " arguments but the "
                                                                      << AsString(side) << " side has " << types.size()
                                                                      << " columns");
            }
        }

        if (tupleLayouts.Probe && tupleLayouts.Build) {
            for (ESide side : EachSide) {
                if (Filters_.OneSide.SelectSide(side) && Filters_.NativeOneSide.SelectSide(side)) {
                    auto prog = Filters_.NativeOneSide.SelectSide(side);
                    if (prog.Bind(columnTypes, columnPermutation, tupleLayouts)) {
                        NativeOneSide_.SelectSide(side) = std::move(prog);
                    }
                }
            }
            if (Filters_.BothSides && Filters_.NativeBothSides) {
                auto prog = Filters_.NativeBothSides;
                if (prog.Bind(columnTypes, columnPermutation, tupleLayouts)) {
                    NativeBothSides_ = std::move(prog);
                }
            }
        }

        const bool needScalarBoth = Filters_.BothSides && !NativeBothSides_;
        TTypeInfoHelper helper;
        for (ESide side : EachSide) {
            const bool needScalarSide = needScalarBoth || (Filters_.OneSide.SelectSide(side) && !NativeOneSide_.SelectSide(side));
            if (!needScalarSide || Filters_.Args.SelectSide(side).empty()) {
                continue;
            }
            Decoders_.SelectSide(side).emplace(helper, columnTypes.SelectSide(side), keyColumns.SelectSide(side),
                                               columnPermutation.SelectSide(side), ctx.HolderFactory);
        }
    }

    void StartProbeRow(TSingleTuple probeRow) {
        ProbeRow_ = probeRow;
        ProbeChecked_ = false;
    }

    bool PairPasses(TSingleTuple buildRow) {
        if (!ProbeChecked_) {
            ProbeChecked_ = true;
            ProbePasses_ = CheckProbe();
        }
        if (!ProbePasses_) {
            return false;
        }
        if (!CheckBuild(buildRow)) {
            return false;
        }
        if (!Filters_.BothSides) {
            return true;
        }
        if (Y_LIKELY(NativeBothSides_.has_value())) {
            return NativeBothSides_->Eval(ProbeRow_, buildRow);
        }
        return Eval(Filters_.BothSides);
    }

    bool IsFullyNative() const noexcept {
        return (!Filters_.OneSide.Probe || NativeOneSide_.Probe.has_value()) &&
               (!Filters_.OneSide.Build || NativeOneSide_.Build.has_value()) &&
               (!Filters_.BothSides || NativeBothSides_.has_value());
    }

  private:
    class TRowDecoder {
      public:
        TRowDecoder(const NUdf::ITypeInfoHelper& helper, const TVector<TType*>& columnTypes,
                    const TVector<ui32>& keyColumns, const TVector<int>& columnPermutation,
                    const THolderFactory& holderFactory)
            : Converter_(MakeScalarLayoutConverter(helper, columnTypes,
                                                   MakeColumnRoles(columnTypes.size(), keyColumns), holderFactory))
            , Permutation_(columnPermutation)
            , Packed_(columnTypes.size())
            , Row_(Permutation_.empty() ? 0 : columnTypes.size())
        {}

        const NUdf::TUnboxedValue* Decode(TSingleTuple tuple) {
            OneTuple_.Reset();
            OneTuple_.AppendTuple(tuple, Converter_->GetTupleLayout());
            Converter_->Unpack(OneTuple_, 0, Packed_.data());
            if (Permutation_.empty()) {
                return Packed_.data();
            }
            for (size_t i = 0; i < Packed_.size(); ++i) {
                Row_[Permutation_[i]] = Packed_[i];
            }
            return Row_.data();
        }

      private:
        IScalarLayoutConverter::TPtr Converter_;
        const TVector<int> Permutation_;
        TPackResult OneTuple_;
        TVector<NUdf::TUnboxedValue> Packed_;
        TVector<NUdf::TUnboxedValue> Row_;
    };

    void BindScalar(ESide side, TSingleTuple row) {
        if (auto& decoder = Decoders_.SelectSide(side)) {
            const NUdf::TUnboxedValue* values = decoder->Decode(row);
            const auto& args = Filters_.Args.SelectSide(side);
            for (size_t i = 0; i < args.size(); ++i) {
                args[i]->SetValue(*Ctx_, NUdf::TUnboxedValue(values[i]));
            }
        }
    }

    bool CheckProbe() {
        if (Y_LIKELY(NativeOneSide_.Probe.has_value())) {
            if (!NativeOneSide_.Probe->Eval(ProbeRow_, TSingleTuple{})) {
                return false;
            }
            if (Filters_.BothSides && !NativeBothSides_) {
                BindScalar(ESide::Probe, ProbeRow_);
            }
            return true;
        }
        if (Filters_.OneSide.Probe || (Filters_.BothSides && !NativeBothSides_)) {
            BindScalar(ESide::Probe, ProbeRow_);
        }
        return !Filters_.OneSide.Probe || Eval(Filters_.OneSide.Probe);
    }

    bool CheckBuild(TSingleTuple buildRow) {
        if (Y_LIKELY(NativeOneSide_.Build.has_value())) {
            if (!NativeOneSide_.Build->Eval(TSingleTuple{}, buildRow)) {
                return false;
            }
            if (Filters_.BothSides && !NativeBothSides_) {
                BindScalar(ESide::Build, buildRow);
            }
            return true;
        }
        if (Filters_.OneSide.Build || (Filters_.BothSides && !NativeBothSides_)) {
            BindScalar(ESide::Build, buildRow);
        }
        return !Filters_.OneSide.Build || Eval(Filters_.OneSide.Build);
    }

    bool Eval(IComputationNode* body) const {
        const NUdf::TUnboxedValue result = body->GetValue(*Ctx_);
        return result && result.Get<bool>();
    }

    TComputationContext* Ctx_;
    TJoinFilters Filters_;
    TSides<std::optional<NNativeJoinFilter::TProgram>> NativeOneSide_;
    std::optional<NNativeJoinFilter::TProgram> NativeBothSides_;
    TSides<std::optional<TRowDecoder>> Decoders_;
    TSingleTuple ProbeRow_{};
    bool ProbeChecked_ = false;
    bool ProbePasses_ = false;
};

}
