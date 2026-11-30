#pragma once

#ifndef KIKIMR_DISABLE_S3_OPS

#include "export_iface.h"

#include <ydb/core/tablet_flat/flat_scan_iface.h>

#include <util/generic/buffer.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/generic/maybe.h>

#include <memory>

class IOutputStream;

namespace NKikimr {
namespace NDataShard {

class IExportDataFormat {
public:
    virtual bool ColumnsOrder(const TVector<ui32>& tags) = 0;
    virtual bool Collect(const NTable::IScan::TRow& row, IOutputStream& out) = 0;
    virtual TMaybe<TBuffer> Flush(bool last) = 0;
    virtual void Clear() = 0;
    // Number of encoded output bytes the format is currently holding internally
    // (data produced but not yet returned via Flush). Formats that write row
    // output directly into the Collect out stream return 0.
    virtual size_t GetReadyOutputBytes() const = 0;
    virtual TString GetError() const = 0;

    virtual ~IExportDataFormat() = default;
}; 

struct TYdbDumpExportSettings {
    TYdbDumpExportSettings& WithColumns(IExport::TTableColumns columns) {
        Columns = std::move(columns);
        return *this;
    }

    IExport::TTableColumns Columns;
};

struct TParquetExportSettings {
    struct TCompressionSettings {
        enum class EAlgorithm {
            Zstd,
        };

        TCompressionSettings& WithAlgorithm(EAlgorithm algorithm) {
            Algorithm = algorithm;
            return *this;
        }

        TCompressionSettings& WithLevel(int level) {
            Level = level;
            return *this;
        }

        EAlgorithm Algorithm = EAlgorithm::Zstd;
        int Level = 3;
    };

    TParquetExportSettings& WithColumns(IExport::TTableColumns columns) {
        Columns = std::move(columns);
        return *this;
    }

    TParquetExportSettings& WithRowGroupSize(ui64 rowGroupSize) {
        RowGroupSize = rowGroupSize;
        return *this;
    }

    TParquetExportSettings& WithRowGroupBytes(ui64 rowGroupBytes) {
        RowGroupBytes = rowGroupBytes;
        return *this;
    }

    TParquetExportSettings& WithCompression(const TCompressionSettings& compressionSettings) {
        CompressionSettings.Emplace(compressionSettings);
        return *this;
    }

    IExport::TTableColumns Columns;
    ui64 RowGroupSize = 10000;
    // The limit on the cell bytes of a row group, 0 for no limit. A row wider than the
    // limit is a row group of its own. The export sets it to the smaller of its batch size
    // and a share of the restore read buffer (see ParquetRowGroupBytesLimit).
    ui64 RowGroupBytes = 32ull << 20;
    TMaybe<TCompressionSettings> CompressionSettings;
};

<<<<<<< HEAD
=======
#ifndef KIKIMR_DISABLE_S3_OPS

class IExportDataFormat {
public:
    virtual bool ColumnsOrder(const TVector<ui32>& tags) = 0;
    virtual bool Collect(const NTable::IScan::TRow& row, IOutputStream& out) = 0;
    virtual TMaybe<TBuffer> Flush(bool last) = 0;
    virtual void Clear() = 0;
    // Number of encoded output bytes the format is currently holding internally
    // (data produced but not yet returned via Flush). Formats that write row
    // output directly into the Collect out stream return 0.
    virtual size_t GetReadyOutputBytes() const = 0;
    // Cell bytes of the rows the format holds unencoded (Parquet: the pending row group).
    // Formats that encode every row at Collect return 0.
    virtual size_t GetPendingInputBytes() const = 0;
    virtual TString GetError() const = 0;

    virtual ~IExportDataFormat() = default;
};

>>>>>>> 77b0e637255 (32 Mb per row group export limit (#54568))
std::unique_ptr<IExportDataFormat> CreateExportDataFormat(TYdbDumpExportSettings&& settings);
std::unique_ptr<IExportDataFormat> CreateExportDataFormat(TParquetExportSettings&& settings);

} // namespace NDataShard
} // namespace NKikimr

#endif // KIKIMR_DISABLE_S3_OPS
