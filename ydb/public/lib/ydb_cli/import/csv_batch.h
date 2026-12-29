#pragma once

#include <util/generic/string.h>

#include <algorithm>
#include <vector>

namespace NYdb::NConsoleClient::NPrivate {

struct TCsvBatch {
    // YdbValue needs individual records for retries. Arrow reads a contiguous CSV document.
    std::vector<TString> Rows;
    TString ArrowInput;

    bool Empty() const {
        return Rows.empty() && ArrowInput.empty();
    }

    void AppendArrowRecord(const TString& record, const TString* header, size_t reserveBytes) {
        if (ArrowInput.empty()) {
            // The final record can cross the byte threshold. Leave room for it
            // without relying on the first record being a typical size.
            const size_t slack = std::min<size_t>(4 * 1024, reserveBytes / 16);
            const size_t dataBytes = std::max(record.size() + 1, reserveBytes + slack);
            ArrowInput.reserve(dataBytes + (header ? header->size() + 1 : 0));
            if (header) {
                ArrowInput.append(*header).append('\n');
            }
        }
        ArrowInput.append(record).append('\n');
    }
};

} // namespace NYdb::NConsoleClient::NPrivate
