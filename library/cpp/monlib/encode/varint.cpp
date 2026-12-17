#include "varint.h"

#include <util/generic/yexception.h>
#include <util/stream/input.h>
#include <util/stream/output.h>

#include <limits>

namespace NMonitoring {
    namespace {
        template <typename TValue, typename TWriteByte>
        ui32 WriteVarUInt(TValue value, TWriteByte writeByte) {
            ui32 written = 0;
            do {
                ui8 byte = value & 0x7f;
                value >>= 7;
                if (value != 0) {
                    byte |= 0x80;
                }
                writeByte(byte);
                ++written;
            } while (value != 0);
            return written;
        }

        template <typename TValue, typename TReadByte>
        EReadResult TryReadVarUInt(TReadByte readByte, TValue* value) {
            constexpr ui32 bits = std::numeric_limits<TValue>::digits;
            constexpr ui32 lastShift = bits / 7 * 7;
            constexpr ui8 lastByteMax = (1u << (bits - lastShift)) - 1;
            TValue result = 0;
            for (ui32 shift = 0; shift <= lastShift; shift += 7) {
                ui8 byte = 0;
                if (!readByte(&byte)) {
                    return EReadResult::ERR_UNEXPECTED_EOF;
                }
                // The last byte must fit the remaining bits and terminate the value.
                if (shift == lastShift && byte > lastByteMax) {
                    return EReadResult::ERR_OVERFLOW;
                }
                result |= static_cast<TValue>(byte & 0x7f) << shift;
                if (!(byte & 0x80)) {
                    *value = result;
                    return EReadResult::OK;
                }
            }
            return EReadResult::ERR_OVERFLOW;
        }

        template <typename TValue>
        EReadResult TryReadVarUInt(IInputStream* input, TValue* value) {
            return TryReadVarUInt([input](ui8* byte) {
                return input->Read(byte, 1) == 1;
            }, value);
        }

        void CheckReadResult(EReadResult result, size_t bits) {
            switch (result) {
                case EReadResult::OK:
                    return;
                case EReadResult::ERR_OVERFLOW:
                    ythrow yexception() << "the data is too long to read ui" << bits;
                case EReadResult::ERR_UNEXPECTED_EOF:
                    ythrow yexception() << "the data unexpectedly ended";
                default:
                    ythrow yexception() << "unknown error while reading varint";
            }
        }

        template <typename TValue>
        TValue ReadVarUInt(IInputStream* input) {
            TValue value = 0;
            CheckReadResult(TryReadVarUInt(input, &value), std::numeric_limits<TValue>::digits);
            return value;
        }

        template <typename TValue>
        size_t ReadVarUInt(const ui8* buf, size_t len, TValue* value) {
            size_t count = 0;
            const auto result = TryReadVarUInt([&](ui8* byte) {
                if (count == len) {
                    return false;
                }
                *byte = buf[count++];
                return true;
            }, value);
            CheckReadResult(result, std::numeric_limits<TValue>::digits);
            return count;
        }
    } // namespace

    ui32 WriteVarUInt32(IOutputStream* output, ui32 value) {
        return WriteVarUInt(value, [output](ui8 byte) { output->Write(byte); });
    }

    ui32 WriteVarUInt64(IOutputStream* output, ui64 value) {
        return WriteVarUInt(value, [output](ui8 byte) { output->Write(byte); });
    }

    ui32 WriteVarUInt64(ui8* buf, ui64 value) {
        return WriteVarUInt(value, [&buf](ui8 byte) { *buf++ = byte; });
    }

    ui32 ReadVarUInt32(IInputStream* input) {
        return ReadVarUInt<ui32>(input);
    }

    ui64 ReadVarUInt64(IInputStream* input) {
        return ReadVarUInt<ui64>(input);
    }

    size_t ReadVarUInt32(const ui8* buf, size_t len, ui32* result) {
        return ReadVarUInt(buf, len, result);
    }

    size_t ReadVarUInt64(const ui8* buf, size_t len, ui64* result) {
        return ReadVarUInt(buf, len, result);
    }

    EReadResult TryReadVarUInt32(IInputStream* input, ui32* value) {
        return TryReadVarUInt(input, value);
    }

    EReadResult TryReadVarUInt64(IInputStream* input, ui64* value) {
        return TryReadVarUInt(input, value);
    }
} // namespace NMonitoring
