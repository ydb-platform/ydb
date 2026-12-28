#pragma once

#include <yql/essentials/minikql/mkql_alloc.h>
#include <yql/essentials/minikql/mkql_string_util.h>
#include <yql/essentials/public/udf/udf_value.h>

#include <util/system/unaligned_mem.h>

#include <cstring>

namespace NKikimr::NMiniKQL {

// Borrowed probes and owning records use the same bytes; only records call Destroy
class TDqHashCombineString {
public:
    static constexpr size_t InlineSize = 15;

    static TDqHashCombineString Borrow(NUdf::TStringRef value) {
        TDqHashCombineString result;
        if (value.Size() <= InlineSize) {
            if (value.Size()) {
                std::memcpy(result.Bytes, value.Data(), value.Size());
            }
            result.Bytes[15] = value.Size() + 1;
        } else {
            WriteUnaligned<const char*>(result.Bytes, value.Data());
            WriteUnaligned<ui32>(result.Bytes + 8, value.Size());
            result.Bytes[15] = ExternalTag;
        }
        return result;
    }

    static TDqHashCombineString Borrow(const NUdf::TUnboxedValuePod& value) {
        return value ? Borrow(value.AsStringRef()) : TDqHashCombineString{};
    }

    bool HasValue() const { return Bytes[15] != 0; }
    bool IsExternal() const { return Bytes[15] == ExternalTag; }

    NUdf::TStringRef AsStringRef() const {
        Y_DEBUG_ABORT_UNLESS(HasValue());
        if (IsExternal()) {
            return {ReadUnaligned<const char*>(Bytes), ReadUnaligned<ui32>(Bytes + 8)};
        }
        return {reinterpret_cast<const char*>(Bytes), ui32(Bytes[15] - 1)};
    }

    TDqHashCombineString Copy() const {
        auto result = *this;
        if (IsExternal()) {
            const auto view = AsStringRef();
            auto* data = static_cast<char*>(MKQLAllocWithSize(view.Size(), EMemorySubPool::Temporary));
            std::memcpy(data, view.Data(), view.Size());
            WriteUnaligned<const char*>(result.Bytes, data);
        }
        return result;
    }

    NUdf::TUnboxedValue ToValue() const {
        return HasValue() ? MakeString(AsStringRef()) : NUdf::TUnboxedValuePod{};
    }

    void Destroy() noexcept {
        if (IsExternal()) {
            const auto view = AsStringRef();
            MKQLFreeWithSize(view.Data(), view.Size(), EMemorySubPool::Temporary);
        }
        *this = {};
    }

    bool Equals(const TDqHashCombineString& other) const {
        return HasValue() == other.HasValue() &&
            (!HasValue() || TStringBuf(AsStringRef()) == TStringBuf(other.AsStringRef()));
    }

private:
    static constexpr ui8 ExternalTag = 17;
    ui8 Bytes[16] = {};
};

static_assert(sizeof(TDqHashCombineString) == 16);

} // namespace NKikimr::NMiniKQL
