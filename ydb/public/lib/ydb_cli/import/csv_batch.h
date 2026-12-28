#pragma once

#include <util/generic/string.h>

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
            ArrowInput.reserve(reserveBytes + (header ? header->size() + 1 : 0));
            if (header) {
                ArrowInput.append(*header).append('\n');
            }
        }
        ArrowInput.append(record).append('\n');
    }
};

} // namespace NYdb::NConsoleClient::NPrivate
