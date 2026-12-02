#pragma once

#include <ydb/core/tx/datashard/hnsw/protos/snapshot.pb.h>
#include <ydb/library/nmslib/snapshot_io/snapshot_io.h>

#include <library/cpp/digest/crc32c/crc32c.h>

#include <istream>
#include <ostream>
#include <streambuf>

namespace NKikimr::NDataShard::NHnswSerialization {

    using NHnswSnapshotIO::ReadWord;
    using NHnswSnapshotIO::WriteWord;

    // Magic, a little-endian uint32 header length, protobuf header, binary
    // payload, and a little-endian CRC32C of everything before the checksum.
    void WriteHeader(std::ostream& out, NKikimrHnsw::TSnapshotHeader header);
    NKikimrHnsw::TSnapshotHeader ReadHeader(std::istream& in, NKikimrHnsw::TSnapshotHeader::EKind kind);
    void WriteChecksum(std::ostream& out, ui32 checksum);
    void CheckChecksum(std::istream& in, ui32 checksum);

    // All snapshot integers (including float bit patterns) are little endian.
    // Hash the stream incrementally so snapshots need not fit in a second buffer.
    class TSnapshotStreamBuf: public std::streambuf {
    public:
        explicit TSnapshotStreamBuf(std::streambuf* stream)
            : Stream(stream)
        {
        }
        ui32 Checksum() const {
            return Crc;
        }

    protected:
        std::streamsize xsputn(const char* data, std::streamsize size) override {
            const auto written = Stream->sputn(data, size);
            UpdateChecksum(data, written);
            return written;
        }
        int_type overflow(int_type ch) override {
            if (traits_type::eq_int_type(ch, traits_type::eof())) {
                return traits_type::not_eof(ch);
            }
            const char byte = traits_type::to_char_type(ch);
            return xsputn(&byte, 1) == 1 ? ch : traits_type::eof();
        }
        std::streamsize xsgetn(char* data, std::streamsize size) override {
            const auto read = Stream->sgetn(data, size);
            UpdateChecksum(data, read);
            return read;
        }
        int_type underflow() override {
            return Stream->sgetc();
        }
        int_type uflow() override {
            auto ch = Stream->sbumpc();
            if (!traits_type::eq_int_type(ch, traits_type::eof())) {
                const char byte = traits_type::to_char_type(ch);
                UpdateChecksum(&byte, 1);
            }
            return ch;
        }

    private:
        void UpdateChecksum(const char* data, std::streamsize size) {
            if (size > 0) {
                Crc = Crc32cExtend(Crc, data, size);
            }
        }
        std::streambuf* Stream;
        ui32 Crc = 0;
    };

} // namespace NKikimr::NDataShard::NHnswSerialization
