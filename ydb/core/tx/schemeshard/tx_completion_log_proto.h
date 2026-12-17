#pragma once

#include "tx_completion_log.h"

#include <optional>
#include <utility>

namespace NKikimrScheme {
    class TCompletedTx;
    class TEvTxCompletionsBatch;
}

namespace NKikimr::NSchemeShard {

class TTxCompletionProtoConverter {
public:
    static NKikimrScheme::TCompletedTx SerializeRecord(const TTxCompletionRecord& record);
    static std::pair<std::optional<TTxCompletionRecord>, TString> ParseRecord(
        const NKikimrScheme::TCompletedTx& proto);
    static NKikimrScheme::TEvTxCompletionsBatch SerializeBatch(
        const TTxCompletionLog::TReadResult& readResult);
};

}
