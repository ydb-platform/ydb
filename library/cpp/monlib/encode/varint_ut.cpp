#include "varint.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/yexception.h>
#include <util/stream/mem.h>
#include <util/stream/str.h>

#include <array>
#include <limits>

using namespace NMonitoring;

namespace {
    void CheckEncoding(ui64 expected, TStringBuf bytes) {
        TString encoded;
        TStringOutput output(encoded);
        UNIT_ASSERT_VALUES_EQUAL(WriteVarUInt64(&output, expected), bytes.size());
        UNIT_ASSERT_STRINGS_EQUAL(encoded, bytes);

        std::array<ui8, MAX_VAR_UINT64_SIZE + 1> buffer;
        buffer.fill(0xa5);
        const auto written = WriteVarUInt64(buffer.data(), expected);
        UNIT_ASSERT_VALUES_EQUAL(written, bytes.size());
        UNIT_ASSERT_STRINGS_EQUAL(TStringBuf(reinterpret_cast<const char*>(buffer.data()), written), bytes);
        UNIT_ASSERT_VALUES_EQUAL(buffer[written], 0xa5);

        const auto* data = reinterpret_cast<const ui8*>(bytes.data());
        ui64 value = 42;
        UNIT_ASSERT_VALUES_EQUAL(ReadVarUInt64(data, bytes.size(), &value), bytes.size());
        UNIT_ASSERT_VALUES_EQUAL(value, expected);
        TMemoryInput input(bytes);
        value = 42;
        UNIT_ASSERT_EQUAL(TryReadVarUInt64(&input, &value), EReadResult::OK);
        UNIT_ASSERT_VALUES_EQUAL(value, expected);
        UNIT_ASSERT(input.Exhausted());
        input.Reset(bytes.data(), bytes.size());
        UNIT_ASSERT_VALUES_EQUAL(ReadVarUInt64(&input), expected);
        UNIT_ASSERT(input.Exhausted());

        if (expected <= std::numeric_limits<ui32>::max()) {
            encoded.clear();
            UNIT_ASSERT_VALUES_EQUAL(WriteVarUInt32(&output, static_cast<ui32>(expected)), bytes.size());
            UNIT_ASSERT_STRINGS_EQUAL(encoded, bytes);
            ui32 value32 = 42;
            UNIT_ASSERT_VALUES_EQUAL(ReadVarUInt32(data, bytes.size(), &value32), bytes.size());
            UNIT_ASSERT_VALUES_EQUAL(value32, expected);
            input.Reset(bytes.data(), bytes.size());
            value32 = 42;
            UNIT_ASSERT_EQUAL(TryReadVarUInt32(&input, &value32), EReadResult::OK);
            UNIT_ASSERT_VALUES_EQUAL(value32, expected);
            UNIT_ASSERT(input.Exhausted());
            input.Reset(bytes.data(), bytes.size());
            UNIT_ASSERT_VALUES_EQUAL(ReadVarUInt32(&input), expected);
            UNIT_ASSERT(input.Exhausted());
        }
    }

    void CheckReadError(TStringBuf bytes, EReadResult error) {
        TMemoryInput input(bytes);
        ui64 value = 42;
        UNIT_ASSERT_EQUAL(TryReadVarUInt64(&input, &value), error);
        UNIT_ASSERT_VALUES_EQUAL(value, 42);
        input.Reset(bytes.data(), bytes.size());
        UNIT_ASSERT_EXCEPTION(ReadVarUInt64(&input), yexception);
        UNIT_ASSERT_EXCEPTION(ReadVarUInt64(reinterpret_cast<const ui8*>(bytes.data()), bytes.size(), &value), yexception);
        UNIT_ASSERT_VALUES_EQUAL(value, 42);
    }
} // namespace

Y_UNIT_TEST_SUITE(TVarIntTest) {
    Y_UNIT_TEST(KnownEncodings) {
        CheckEncoding(0, TStringBuf("\x00", 1));
        CheckEncoding(1, "\x01");
        CheckEncoding(127, "\x7f");
        CheckEncoding(128, "\x80\x01");
        CheckEncoding(255, "\xff\x01");
        CheckEncoding(256, "\x80\x02");
        CheckEncoding(624485, "\xe5\x8e\x26");
        CheckEncoding(std::numeric_limits<ui32>::max(), "\xff\xff\xff\xff\x0f");
        CheckEncoding(ui64{1} << 32, "\x80\x80\x80\x80\x10");
        CheckEncoding(std::numeric_limits<ui64>::max(), "\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01");
    }

    Y_UNIT_TEST(LengthBoundaries) {
        for (ui32 shift = 7; shift <= 63; shift += 7) {
            const ui64 boundary = ui64{1} << shift;
            const size_t groups = shift / 7;
            CheckEncoding(boundary - 1, TString(groups - 1, '\xff') + '\x7f');
            CheckEncoding(boundary, TString(groups, '\x80') + '\x01');
            CheckEncoding(boundary + 1, TString("\x81") + TString(groups - 1, '\x80') + '\x01');
        }
    }

    Y_UNIT_TEST(SequentialValues) {
        const ui64 values[] = {0, 127, 128, std::numeric_limits<ui32>::max(), ui64{1} << 32, ui64{1} << 63, std::numeric_limits<ui64>::max()};
        TString encoded;
        TStringOutput output(encoded);
        for (auto value : values) {
            WriteVarUInt64(&output, value);
        }
        TMemoryInput input(encoded);
        const auto* data = reinterpret_cast<const ui8*>(encoded.data());
        size_t offset = 0;
        for (auto expected : values) {
            UNIT_ASSERT_VALUES_EQUAL(ReadVarUInt64(&input), expected);
            ui64 value = 42;
            offset += ReadVarUInt64(data + offset, encoded.size() - offset, &value);
            UNIT_ASSERT_VALUES_EQUAL(value, expected);
            UNIT_ASSERT_VALUES_EQUAL(input.Avail(), encoded.size() - offset);
        }
        UNIT_ASSERT_VALUES_EQUAL(offset, encoded.size());
        UNIT_ASSERT(input.Exhausted());
    }

    Y_UNIT_TEST(NonMinimalEncodings) {
        // Match the existing ui32 reader: redundant zero groups are allowed.
        for (size_t count = 2; count <= MAX_VAR_UINT64_SIZE; ++count) {
            TString bytes(count, '\x80');
            bytes.back() = 0;
            for (ui64 expected : {ui64{0}, ui64{1}}) {
                bytes.front() = static_cast<char>(0x80 | expected);
                TMemoryInput input(bytes);
                ui64 value = 42;
                UNIT_ASSERT_EQUAL(TryReadVarUInt64(&input, &value), EReadResult::OK);
                UNIT_ASSERT_VALUES_EQUAL(value, expected);
                UNIT_ASSERT(input.Exhausted());
                value = 42;
                UNIT_ASSERT_VALUES_EQUAL(ReadVarUInt64(reinterpret_cast<const ui8*>(bytes.data()), bytes.size(), &value), bytes.size());
                UNIT_ASSERT_VALUES_EQUAL(value, expected);
            }
        }
    }

    Y_UNIT_TEST(Truncated64) {
        for (size_t count = 0; count < MAX_VAR_UINT64_SIZE; ++count) {
            CheckReadError(TString(count, '\x80'), EReadResult::ERR_UNEXPECTED_EOF);
        }
        ui64 value = 42;
        UNIT_ASSERT_EXCEPTION(ReadVarUInt64(nullptr, 0, &value), yexception);
        UNIT_ASSERT_VALUES_EQUAL(value, 42);
    }

    Y_UNIT_TEST(Overflow64) {
        TString bytes(MAX_VAR_UINT64_SIZE, '\xff');
        for (ui32 lastByte = 2; lastByte <= 255; ++lastByte) {
            bytes.back() = static_cast<char>(lastByte);
            CheckReadError(bytes, EReadResult::ERR_OVERFLOW);
        }
        bytes.push_back(0);
        CheckReadError(bytes, EReadResult::ERR_OVERFLOW);
        TMemoryInput input(bytes);
        ui64 value = 42;
        UNIT_ASSERT_EQUAL(TryReadVarUInt64(&input, &value), EReadResult::ERR_OVERFLOW);
        UNIT_ASSERT_VALUES_EQUAL(input.Avail(), 1);
    }

    Y_UNIT_TEST(RejectOverflowingPayload32Stream) {
        const ui8 bytes[] = {0xff, 0xff, 0xff, 0xff, 0x10};
        TMemoryInput input(bytes, sizeof(bytes));
        ui32 value = 42;
        UNIT_ASSERT_EQUAL(TryReadVarUInt32(&input, &value), EReadResult::ERR_OVERFLOW);
        UNIT_ASSERT_VALUES_EQUAL(value, 42);
        input.Reset(bytes, sizeof(bytes));
        UNIT_ASSERT_EXCEPTION(ReadVarUInt32(&input), yexception);
    }

    Y_UNIT_TEST(RejectOverflowingPayload32Buffer) {
        const ui8 bytes[] = {0xff, 0xff, 0xff, 0xff, 0x10};
        ui32 value = 42;
        UNIT_ASSERT_EXCEPTION(ReadVarUInt32(bytes, sizeof(bytes), &value), yexception);
        UNIT_ASSERT_VALUES_EQUAL(value, 42);
    }

    Y_UNIT_TEST(Truncated32) {
        for (size_t count = 0; count < 5; ++count) {
            const TString bytes(count, '\x80');
            TMemoryInput input(bytes);
            ui32 value = 42;
            UNIT_ASSERT_EQUAL(TryReadVarUInt32(&input, &value), EReadResult::ERR_UNEXPECTED_EOF);
            UNIT_ASSERT_VALUES_EQUAL(value, 42);
            UNIT_ASSERT_EXCEPTION(ReadVarUInt32(reinterpret_cast<const ui8*>(bytes.data()), bytes.size(), &value), yexception);
            UNIT_ASSERT_VALUES_EQUAL(value, 42);
        }
    }
} // Y_UNIT_TEST_SUITE(TVarIntTest)
