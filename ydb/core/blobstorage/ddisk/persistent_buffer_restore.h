#pragma once

#include "persistent_buffer.h"

#include <deque>
#include <vector>

namespace NKikimr::NDDisk {

    // A record descriptor read from a data header during persistent buffer restore.
    struct TPersistentBufferRestoreCandidate {
        TPersistentBufferRecordId Id;
        // Write sequence of the data header (TPersistentBufferHeader::RecordLsn). Headers written
        // without the sequence (before it was introduced, or by an older binary) carry 0.
        ui64 Sequence = 0;
        // Record.Sectors[0] is the header sector, the rest are data sectors.
        TPersistentBuffer::TRecord Record;
        // The namespace is registered, no barrier or erase covers the record, and every data sector matches
        // its checksum.
        bool Valid = false;
    };

    enum class EPersistentBufferRestoreVerdict : ui8 {
        Keep,
        // Not valid, or superseded by another header.
        Drop,
        // Shares a data sector with a kept record, and nothing on disk tells which of them is live. If another
        // copy of the record is kept, the scan order decides between Conflict and Drop.
        Conflict,
    };

    // A deque lets restore free the candidates one by one while it moves millions of them to their buffers.
    using TPersistentBufferRestoreCandidates = std::deque<TPersistentBufferRestoreCandidate>;

    // Chooses the candidates that restore keeps: the result has one verdict per candidate. The candidates
    // of one header must be adjacent. Kept candidates have distinct keys and never share a data sector.
    std::vector<EPersistentBufferRestoreVerdict> SelectRestoredPersistentBufferRecords(
        const TPersistentBufferRestoreCandidates& candidates);

} // NKikimr::NDDisk
