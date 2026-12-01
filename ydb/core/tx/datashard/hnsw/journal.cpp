#include "journal.h"
#include "serialization.h"

#include <util/generic/yexception.h>

namespace NKikimr::NDataShard {
    namespace {

        using namespace NHnswSerialization;
        using NKikimrHnsw::TSnapshotHeader;

        void WriteBytes(std::ostream& out, TStringBuf value) {
            Y_ENSURE(value.size() <= Max<ui32>(), "HNSW journal value is too large");
            WriteWord<ui32>(out, value.size());
            out.write(value.data(), value.size());
        }

        TString ReadBytes(std::istream& in, ui64& budget) {
            const ui64 size = ReadWord<ui32>(in);
            if (size > budget) {
                ythrow yexception() << "HNSW journal exceeds memory budget";
            }
            budget -= size;
            TString value = TString::Uninitialized(size);
            if (!in.read(value.Detach(), size)) {
                ythrow yexception() << "Truncated HNSW journal value";
            }
            return value;
        }

    } // namespace

    void THnswJournalSnapshot::Save(std::ostream& destination) const {
        NHnswSerialization::TSnapshotStreamBuf buffer(destination.rdbuf());
        std::ostream output(&buffer);
        output.exceptions(std::ios::badbit | std::ios::failbit);
        TSnapshotHeader header;
        header.SetKind(TSnapshotHeader::JOURNAL);
        header.SetEntryCount(Changes.size());
        if (!LowerReadVersion.IsMin()) {
            LowerReadVersion.ToProto(header.MutableJournalLowerReadVersion());
        }
        WriteHeader(output, std::move(header));
        for (const auto& change : Changes) {
            WriteBytes(output, change.Key);
            WriteWord(output, change.Version.Step);
            WriteWord(output, change.Version.TxId);
            WriteWord<ui8>(output, bool(change.Vector));
            if (change.Vector) {
                WriteBytes(output, *change.Vector);
            }
        }
        WriteChecksum(destination, buffer.Checksum());
    }

    std::shared_ptr<THnswJournalSnapshot> THnswJournalSnapshot::Load(std::istream& source, ui64 budget) {
        NHnswSerialization::TSnapshotStreamBuf buffer(source.rdbuf());
        std::istream input(&buffer);
        const auto header = ReadHeader(input, TSnapshotHeader::JOURNAL);
        const auto count = header.GetEntryCount();
        if (count > budget / sizeof(TChange)) {
            ythrow yexception() << "HNSW journal exceeds memory budget";
        }
        budget -= count * sizeof(TChange);
        auto result = std::make_shared<THnswJournalSnapshot>();
        result->LowerReadVersion = TRowVersion::FromProto(header.GetJournalLowerReadVersion());
        result->Changes.reserve(count);
        for (ui64 i = 0; i < count; ++i) {
            TChange change;
            change.Key = ReadBytes(input, budget);
            change.Version.Step = ReadWord<ui64>(input);
            change.Version.TxId = ReadWord<ui64>(input);
            const auto present = ReadWord<ui8>(input);
            if (present > 1) {
                ythrow yexception() << "Invalid HNSW journal entry";
            }
            if (present) {
                change.Vector = ReadBytes(input, budget);
            }
            result->Changes.push_back(std::move(change));
        }
        CheckChecksum(source, buffer.Checksum());
        return result;
    }

} // namespace NKikimr::NDataShard
