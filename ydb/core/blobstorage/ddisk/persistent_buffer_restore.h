#pragma once

#include "persistent_buffer.h"

#include <deque>
#include <vector>

namespace NKikimr::NDDisk {

    // A record descriptor read from a data header during persistent buffer restore.
    struct TPersistentBufferRestoreCandidate {
        TPersistentBufferRecordId Id;
        // Write sequence shared by all records of the data header (TPersistentBufferHeader::RecordLsn).
        ui64 Sequence = 0;
        // Record.Sectors[0] is the header sector, the rest are data sectors.
        TPersistentBuffer::TRecord Record;
        // The namespace is registered, no barrier or erase covers the record, and every data sector matches
        // its checksum.
        bool Valid = false;
    };

    // A deque lets restore free the candidates one by one while it moves millions of them to their buffers.
    using TPersistentBufferRestoreCandidates = std::deque<TPersistentBufferRestoreCandidate>;

    // Returns one bit per candidate in scan order. Candidates of one header must be adjacent.
    // Kept candidates have distinct keys and never share a data sector.
    std::vector<bool> SelectRestoredPersistentBufferRecords(
        const TPersistentBufferRestoreCandidates& candidates);

} // NKikimr::NDDisk
