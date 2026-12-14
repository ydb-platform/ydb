#include "serialization.h"
#include "journal.h"

#include <string>
#include <string_view>

namespace NKikimr::NDataShard::NHnswSerialization {
    namespace {
        constexpr std::string_view Magic = "YHNS";
        constexpr ui32 MaxHeaderBytes = 4096;
        using NKikimrHnsw::TSnapshotHeader;
    }

    void WriteHeader(std::ostream& out, TSnapshotHeader header) {
        header.SetVersion(HnswSnapshotFormatVersion);
        header.SetChecksum(TSnapshotHeader::CRC32C);
        const auto bytes = header.SerializeAsString();
        Y_ENSURE(!bytes.empty() && bytes.size() <= MaxHeaderBytes, "Invalid HNSW snapshot header size");
        out.write(Magic.data(), Magic.size());
        WriteWord<ui32>(out, bytes.size());
        out.write(bytes.data(), bytes.size());
    }

    TSnapshotHeader ReadHeader(std::istream& in, TSnapshotHeader::EKind kind) {
        char magic[Magic.size()];
        if (!in.read(magic, sizeof(magic)) || std::string_view(magic, sizeof(magic)) != Magic) {
            ythrow yexception() << "Unsupported HNSW snapshot format";
        }
        const ui32 size = ReadWord<ui32>(in);
        if (!size || size > MaxHeaderBytes) {
            ythrow yexception() << "Invalid HNSW snapshot header size";
        }
        std::string bytes(size, '\0');
        TSnapshotHeader header;
        if (!in.read(bytes.data(), bytes.size()) || !header.ParseFromArray(bytes.data(), bytes.size())
                || header.GetVersion() != HnswSnapshotFormatVersion || header.GetKind() != kind
                || header.GetChecksum() != TSnapshotHeader::CRC32C || !header.HasEntryCount()
                || header.HasGraph() != (kind == TSnapshotHeader::GRAPH)) {
            ythrow yexception() << "Invalid or unsupported HNSW snapshot header";
        }
        return header;
    }

    void WriteChecksum(std::ostream& out, ui32 checksum) {
        WriteWord(out, checksum);
        if (!out) {
            ythrow yexception() << "Cannot write HNSW snapshot checksum";
        }
    }

    void CheckChecksum(std::istream& in, ui32 checksum) {
        if (ReadWord<ui32>(in) != checksum) {
            ythrow yexception() << "HNSW snapshot checksum mismatch";
        }
        if (in.peek() != std::char_traits<char>::eof()) {
            ythrow yexception() << "Trailing data in HNSW snapshot";
        }
    }
} // namespace NKikimr::NDataShard::NHnswSerialization
