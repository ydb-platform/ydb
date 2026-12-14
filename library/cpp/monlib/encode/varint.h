#pragma once

#include <util/system/types.h>

class IInputStream;
class IOutputStream;

namespace NMonitoring {
    constexpr size_t MAX_VAR_UINT64_SIZE = 10;

    // Write canonical unsigned LEB128 and return the number of bytes written.
    ui32 WriteVarUInt32(IOutputStream* output, ui32 value);
    ui32 WriteVarUInt64(IOutputStream* output, ui64 value);

    // Writes exactly the encoded length. MAX_VAR_UINT64_SIZE bytes suffice for any value.
    ui32 WriteVarUInt64(ui8* buf, ui64 value);

    // Read one unsigned LEB128 value; throw on overflow or unexpected EOF.
    // Non-minimal encodings are accepted. Buffer overloads return bytes consumed.
    ui32 ReadVarUInt32(IInputStream* input);
    ui64 ReadVarUInt64(IInputStream* input);
    size_t ReadVarUInt32(const ui8* buf, size_t len, ui32* result);
    size_t ReadVarUInt64(const ui8* buf, size_t len, ui64* result);

    enum class EReadResult {
        OK,
        ERR_OVERFLOW,
        ERR_UNEXPECTED_EOF,
    };

    // Leave the output value unchanged on error; input may have been consumed.
    [[nodiscard]]
    EReadResult TryReadVarUInt32(IInputStream* input, ui32* value);
    [[nodiscard]]
    EReadResult TryReadVarUInt64(IInputStream* input, ui64* value);
} // namespace NMonitoring
