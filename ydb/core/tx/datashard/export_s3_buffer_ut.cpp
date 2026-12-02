#include "export_s3_buffer.h"

#include <ydb/core/tx/datashard/backup_restore_traits.h>
#include <ydb/core/tx/datashard/export_scan.h>

#include <library/cpp/streams/zstd/zstd.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/array_ref.h>
#include <util/generic/size_literals.h>
#include <util/stream/mem.h>
#include <util/string/join.h>

#ifndef KIKIMR_DISABLE_S3_OPS

namespace NKikimr::NDataShard {

using NBackupRestoreTraits::EDataFormat;

class TExportS3BufferFixture : public NUnitTest::TBaseFixture {
public:
    void SetUp(NUnitTest::TTestContext&) override {
        TVector<ui32> tags;
        {
            ui32 tag = 0;
            Columns[tag] = TUserTable::TUserColumn(NScheme::TTypeInfo(NScheme::NTypeIds::Uint32), "", "key", true);
            tags.push_back(tag);
        }

        for (ui32 tag = 1; tag < 20; ++tag) {
            auto name = "value" + ToString(tag);
            Columns[tag] = TUserTable::TUserColumn(NScheme::TTypeInfo(NScheme::NTypeIds::String), "", name, false);
            tags.push_back(tag);
        }
        Tags.swap(tags);
    }

    TS3ExportBufferSettings& Settings() {
        return S3ExportBufferSettings;
    }

    IExport::TTableColumns& TableColumns() {
        return Columns;
    }

    NExportScan::IBuffer* CreateBuffer(EDataFormat dataFormat) {
        TS3ExportBufferSettings settings = S3ExportBufferSettings;
        settings.WithColumns(Columns);

        NExportScan::IBuffer* buffer = nullptr;
        switch (dataFormat) {
        case EDataFormat::YdbDump:
            {
                TYdbDumpExportSettings dataFormatSettings;
                dataFormatSettings.WithColumns(Columns);
                auto dataFormat = CreateExportDataFormat(std::move(dataFormatSettings));
                buffer = CreateS3ExportBuffer(std::move(settings), std::move(dataFormat));
                break;
            }
        case EDataFormat::Parquet:
            {
                TParquetExportSettings dataFormatSettings;
                dataFormatSettings.WithColumns(Columns);
                dataFormatSettings.WithRowGroupSize(100);
                // Mirror production: Parquet handles compression internally, so
                // buffer-level compression is disabled and the codec is forwarded
                // to the Parquet writer instead.
                if (settings.CompressionSettings) {
                    dataFormatSettings.WithCompression(TParquetExportSettings::TCompressionSettings()
                        .WithAlgorithm(TParquetExportSettings::TCompressionSettings::EAlgorithm::Zstd)
                        .WithLevel(settings.CompressionSettings->CompressionLevel));
                    settings.WithoutCompression();
                }
                auto dataFormat = CreateExportDataFormat(std::move(dataFormatSettings));
                buffer = CreateS3ExportBuffer(std::move(settings), std::move(dataFormat));
                break;
            }
        case EDataFormat::Invalid:
            break;
        }

        if (!buffer) {
            return nullptr;
        }

        buffer->ColumnsOrder(Tags);

        return buffer;
    }

    NExportScan::IBuffer* Buffer(EDataFormat dataFormat) {
        THolder<NExportScan::IBuffer>* exportBuffer = nullptr;
        switch (dataFormat) {
            case EDataFormat::YdbDump:
                exportBuffer = &S3ExportBuffer;
                break;
            case EDataFormat::Parquet:
                exportBuffer = &ParquetBuffer;
                break;
            case EDataFormat::Invalid:
                break;
        }

        if (!exportBuffer) {
            return nullptr;
        }

        if (!*exportBuffer) {
            exportBuffer->Reset(CreateBuffer(dataFormat));
        }
        return exportBuffer->Get();
    }

    bool CollectKeyValue(EDataFormat dataFormat, ui32 k, TStringBuf v) {
        NTable::IScan::TRow row;
        row.Init(Columns.size());
        row.Set(0, NKikimr::NTable::ECellOp::Set, NKikimr::TCell::Make(k));
        // The cells below reference the backing strings, so they must outlive the Collect() call.
        TVector<TString> values;
        values.reserve(Columns.size());
        for (ui32 tag = 1; tag < Columns.size(); ++tag) {
            const auto& value = values.emplace_back(TStringBuilder() << v << "_" << tag << "_" << k);
            row.Set(tag, NKikimr::NTable::ECellOp::Set, NKikimr::TCell(value.data(), value.size()));
        }
        auto buffer = Buffer(dataFormat);
        auto res = buffer->Collect(row);
        return res;
    }

    // Tests impl
    void TestMinBufferSize(EDataFormat dataFormat, ui64 minBufferSize) {
        if (dataFormat == EDataFormat::Invalid) {
            return;
        }

        for (ui32 i = 0; i < 10000; ++i) {
            UNIT_ASSERT(CollectKeyValue(dataFormat, i, TString("v") * 16));
            NExportScan::IBuffer::TStats stats;
            auto buffer = Buffer(dataFormat);
            if (buffer->IsFilled()) {
                THolder<NActors::IEventBase> event(buffer->PrepareEvent(false, stats));
                UNIT_ASSERT(event);
                auto* evBuffer = dynamic_cast<NKikimr::NDataShard::TEvExportScan::TEvBuffer<TBuffer>*>(event.get());
                UNIT_ASSERT(evBuffer);
                UNIT_ASSERT_GE_C(evBuffer->Buffer.Size(), minBufferSize, "Got buffer size " << evBuffer->Buffer.Size() << ". Iteration: " << i);
            }
        }
    }

public:
    TVector<ui32> Tags;
    IExport::TTableColumns Columns;
    TS3ExportBufferSettings S3ExportBufferSettings;
    THolder<NExportScan::IBuffer> S3ExportBuffer;
    THolder<NExportScan::IBuffer> ParquetBuffer;
};

Y_UNIT_TEST_SUITE_F(ExportS3BufferTest, TExportS3BufferFixture) {
    Y_UNIT_TEST(TableShardDigestRestartsWithMultipartScan) {
        const auto format = EDataFormat::YdbDump;
        Settings().ComputeTableShardDigest = true;
        auto* buffer = Buffer(format);
        const auto flush = [&](bool last) {
            NExportScan::IBuffer::TStats stats;
            THolder<NActors::IEventBase> event(buffer->PrepareEvent(last, stats));
            const auto* batch = dynamic_cast<const TEvExportScan::TEvBuffer<TBuffer>*>(event.Get());
            UNIT_ASSERT(batch);
            return batch->TableShardDigest;
        };
        const auto restart = [&] {
            buffer->Clear();
            buffer->ColumnsOrder(Tags);
        };

        UNIT_ASSERT(CollectKeyValue(format, 1, "first"));
        UNIT_ASSERT(CollectKeyValue(format, 2, "second"));
        const auto expected = flush(true);
        UNIT_ASSERT(!expected.empty());

        restart();
        UNIT_ASSERT(CollectKeyValue(format, 9, "abandoned"));
        UNIT_ASSERT(flush(false).empty());

        restart();
        UNIT_ASSERT(CollectKeyValue(format, 1, "first"));
        UNIT_ASSERT(flush(false).empty());
        UNIT_ASSERT(CollectKeyValue(format, 2, "second"));
        UNIT_ASSERT_VALUES_EQUAL(flush(true), expected);
    }

    Y_UNIT_TEST(MinBufferSize, EDataFormat) {
        ui64 minBufferSize = 100000;
        auto dataFormat = Arg<0>();
        Settings()
            .WithMaxRows(2)
            .WithMinBytes(minBufferSize)
            .WithMaxBytes(1'000'000);

        TestMinBufferSize(dataFormat, minBufferSize);
    }

    Y_UNIT_TEST(MinBufferSizeSmall, EDataFormat) {
        ui64 minBufferSize = 1000;
        auto dataFormat = Arg<0>();
        Settings()
            .WithMaxRows(2)
            .WithMinBytes(minBufferSize)
            .WithMaxBytes(1'000'000);

        TestMinBufferSize(dataFormat, minBufferSize);
    }

    Y_UNIT_TEST(MinBufferSizeWithCompression, EDataFormat) {
        ui64 minBufferSize = 100000;
        auto dataFormat = Arg<0>();
        Settings()
            .WithCompression(TS3ExportBufferSettings::ZstdCompression(20))
            .WithMaxRows(2)
            .WithMinBytes(minBufferSize)
            .WithMaxBytes(1'000'000);

        TestMinBufferSize(dataFormat, minBufferSize);
    }

    Y_UNIT_TEST(MinBufferSizeWithCompressionAndEncryption, EDataFormat) {
        ui64 minBufferSize = 100000;
        auto dataFormat = Arg<0>();
        Settings()
            .WithCompression(TS3ExportBufferSettings::ZstdCompression(20))
            .WithEncryption(TS3ExportBufferSettings::TEncryptionSettings()
                .WithAlgorithm("AES-256-GCM")
                .WithIV(NBackup::TEncryptionIV::Generate())
                .WithKey(NBackup::TEncryptionKey("256 bit test symmetric key bytes")))
            .WithMaxRows(2)
            .WithMinBytes(minBufferSize)
            .WithMaxBytes(1'000'000);

        TestMinBufferSize(dataFormat, minBufferSize);
    }

    Y_UNIT_TEST(EncryptedBatchWithLargeLastRow) {
        // Use a key and one value column so every input row is smaller than 8 MiB.
        for (ui32 tag = 2; tag < Tags.size(); ++tag) {
            TableColumns().erase(tag);
        }
        Tags.resize(2);

        const ui64 maxBytes = 32_MB;
        const NBackup::TEncryptionKey key("256 bit test symmetric key bytes");
        const auto iv = NBackup::TEncryptionIV::Generate();
        Settings()
            .WithEncryption(TS3ExportBufferSettings::TEncryptionSettings()
                .WithAlgorithm("AES-256-GCM")
                .WithKey(key)
                .WithIV(iv))
            .WithMaxRows(Max<ui64>())
            .WithMinBytes(5_MB)
            .WithMaxBytes(maxBytes);

        const auto dataFormat = EDataFormat::YdbDump;
        auto* buffer = Buffer(dataFormat);
        TString expected;
        TBuffer encrypted;
        ui64 exportedRows = 0;
        const auto flush = [&](bool last) {
            NExportScan::IBuffer::TStats stats;
            THolder<NActors::IEventBase> event(buffer->PrepareEvent(last, stats));
            UNIT_ASSERT_C(event, buffer->GetError());
            auto* evBuffer = dynamic_cast<TEvExportScan::TEvBuffer<TBuffer>*>(event.Get());
            UNIT_ASSERT(evBuffer);
            encrypted.Append(evBuffer->Buffer.Data(), evBuffer->Buffer.Size());
            exportedRows += stats.Rows;
        };
        const auto collect = [&](ui32 rowKey, TStringBuf value, TStringBuf escapedValue) {
            UNIT_ASSERT_C(CollectKeyValue(dataFormat, rowKey, value), buffer->GetError());
            expected += TStringBuilder() << rowKey << ",\"" << escapedValue << "_1_" << rowKey << "\"\n";
            // Follow the export scanner: check the batch limit after every row.
            if (buffer->IsFilled()) {
                flush(false);
            }
        };

        const TString smallValue(1_MB, 'a');
        for (ui32 rowKey = 0; rowKey < 31; ++rowKey) {
            collect(rowKey, smallValue, smallValue);
        }
        UNIT_ASSERT_LT(expected.size(), maxBytes);

        // CGI escaping expands each byte into "%01": 31 MiB + 21 MiB exceeds
        // the encrypted block limit even though the batch limit is only 32 MiB.
        const TString largeValue(7_MB, '\1');
        const TString escapedLargeValue = TString("%01") * largeValue.size();
        UNIT_ASSERT_GT(expected.size() + escapedLargeValue.size(), NBackup::MAX_BLOCK_SIZE);
        collect(31, largeValue, escapedLargeValue);
        flush(true);

        UNIT_ASSERT_VALUES_EQUAL(exportedRows, 32);
        const TBuffer decrypted = NBackup::TEncryptedFileDeserializer::DecryptFullFile(key, iv, std::move(encrypted));
        UNIT_ASSERT_VALUES_EQUAL(decrypted.Size(), expected.size());
        UNIT_ASSERT_C(TStringBuf(decrypted.Data(), decrypted.Size()) == expected,
            "Decrypted export differs from the original rows");
    }

    Y_UNIT_TEST(MaxBytesCapsUncompressedSizeWithZstd) {
        const ui64 maxBytes = 32'000;
        Settings()
            .WithCompression(TS3ExportBufferSettings::ZstdCompression(10))
            .WithMaxRows(Max<ui64>())
            .WithMinBytes(1)
            .WithMaxBytes(maxBytes);

        const auto dataFormat = EDataFormat::YdbDump;
        ui64 flushes = 0;
        for (ui32 i = 0; i < 20'000; ++i) {
            UNIT_ASSERT(CollectKeyValue(dataFormat, i, TString(256, 'a')));
            auto* buffer = Buffer(dataFormat);
            if (!buffer->IsFilled()) {
                continue;
            }

            NExportScan::IBuffer::TStats stats;
            THolder<NActors::IEventBase> event(buffer->PrepareEvent(false, stats));
            UNIT_ASSERT(event);
            ++flushes;
            // zstd accumulates more rows before compressing the data and sending it to output. Multiplier ~ *6x
            UNIT_ASSERT_LE_C(stats.BytesRead, maxBytes * 6,
                "BytesRead=" << stats.BytesRead << " maxBytes=" << maxBytes
                << " iteration=" << i);
        }
        UNIT_ASSERT_GT_C(flushes, 0, "expected at least one flush under MaxBytes");
    }

    // Highly compressible data with zstd: the compressed output stays below MinBytes for a long time,
    // so the buffer keeps collecting rows. The raw rows must not be accumulated in memory meanwhile,
    // the memory usage has to stay bounded by MaxBytes regardless of the compression ratio.
    Y_UNIT_TEST(MemoryIsBoundedWithZstdAndMinBytes) {
        const ui64 minBytes = 64'000;
        const ui64 maxBytes = 128'000;
        Settings()
            .WithCompression(TS3ExportBufferSettings::ZstdCompression(1))
            .WithMaxRows(Max<ui64>())
            .WithMinBytes(minBytes)
            .WithMaxBytes(maxBytes);

        const auto dataFormat = EDataFormat::YdbDump;
        const TString value(1024, 'a');

        TString expected;
        TString compressed;
        ui64 flushes = 0;
        ui64 rawBytesPerFlush = 0;
        ui64 maxMemoryBytes = 0;
        for (ui32 i = 0; i < 100'000 && flushes < 2; ++i) {
            UNIT_ASSERT(CollectKeyValue(dataFormat, i, value));
            expected += ToString(i);
            for (ui32 tag = 1; tag < Columns.size(); ++tag) {
                expected += TStringBuilder() << ",\"" << value << "_" << tag << "_" << i << "\"";
            }
            expected += "\n";

            auto* buffer = Buffer(dataFormat);
            maxMemoryBytes = Max(maxMemoryBytes, buffer->GetMemoryBytes());
            if (!buffer->IsFilled()) {
                UNIT_ASSERT_LT_C(buffer->GetMemoryBytes(), maxBytes,
                    "Buffer is not filled but holds " << buffer->GetMemoryBytes() << " bytes in memory"
                    << ", maxBytes=" << maxBytes << ", iteration=" << i);
                continue;
            }

            NExportScan::IBuffer::TStats stats;
            THolder<NActors::IEventBase> event(buffer->PrepareEvent(false, stats));
            UNIT_ASSERT(event);
            auto* evBuffer = dynamic_cast<TEvExportScan::TEvBuffer<TBuffer>*>(event.Get());
            UNIT_ASSERT(evBuffer);
            UNIT_ASSERT_GE(evBuffer->Buffer.Size(), minBytes);
            compressed.append(evBuffer->Buffer.Data(), evBuffer->Buffer.Size());
            rawBytesPerFlush = Max(rawBytesPerFlush, stats.BytesRead);
            ++flushes;
        }
        UNIT_ASSERT_VALUES_EQUAL(flushes, 2);
        // The scenario is meaningful only if the compression ratio is high enough for the raw data
        // of a single part to exceed MaxBytes
        UNIT_ASSERT_GT_C(rawBytesPerFlush, maxBytes * 4, "rawBytesPerFlush=" << rawBytesPerFlush);
        Cerr << "Raw bytes per flush: " << rawBytesPerFlush << ", max memory: " << maxMemoryBytes << Endl;

        TMemoryInput compressedInput(compressed);
        TZstdDecompress decompress(&compressedInput);
        UNIT_ASSERT_VALUES_EQUAL(decompress.ReadAll(), expected);
    }

    // With no minimum, the row limit sends a part even while zstd has consumed the rows
    // without emitting output yet: ending the frame produces the part.
    Y_UNIT_TEST(RowsLimitFlushesZstdBeforeOutput) {
        const ui32 maxRows = 10;
        Settings()
            .WithCompression(TS3ExportBufferSettings::ZstdCompression(1))
            .WithMaxRows(maxRows)
            .WithMinBytes(0)
            .WithMaxBytes(1_MB);

        const auto dataFormat = EDataFormat::YdbDump;
        TString expected;
        TString compressed;
        TVector<ui32> filledAfterRow;
        for (ui32 i = 0; i < 3 * maxRows; ++i) {
            UNIT_ASSERT(CollectKeyValue(dataFormat, i, "v"));
            expected += ToString(i);
            for (ui32 tag = 1; tag < Columns.size(); ++tag) {
                expected += TStringBuilder() << ",\"v_" << tag << "_" << i << "\"";
            }
            expected += "\n";

            auto* buffer = Buffer(dataFormat);
            if (!buffer->IsFilled()) {
                continue;
            }
            filledAfterRow.push_back(i + 1);

            NExportScan::IBuffer::TStats stats;
            THolder<NActors::IEventBase> event(buffer->PrepareEvent(false, stats));
            UNIT_ASSERT_C(event, buffer->GetError());
            auto* evBuffer = dynamic_cast<TEvExportScan::TEvBuffer<TBuffer>*>(event.Get());
            UNIT_ASSERT(evBuffer);
            UNIT_ASSERT_C(evBuffer->Buffer.Size() > 0, "empty part after row " << i);
            UNIT_ASSERT_VALUES_EQUAL(stats.Rows, maxRows);
            compressed.append(evBuffer->Buffer.Data(), evBuffer->Buffer.Size());
        }
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq(",", filledAfterRow), "10,20,30");

        TMemoryInput compressedInput(compressed);
        TZstdDecompress decompress(&compressedInput);
        UNIT_ASSERT_VALUES_EQUAL(decompress.ReadAll(), expected);
    }
}

} // namespace NKikimr::NDataShard

#endif // KIKIMR_DISABLE_S3_OPS
