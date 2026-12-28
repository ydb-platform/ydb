#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/codecs.h>

#include <util/generic/vector.h>

namespace NYdb::NConsoleClient {

// Keep this default in its own object file. Some CLI binaries supply their own list.
TVector<NTopic::ECodec> InitAllowedCodecs() {
    return {NTopic::ECodec::RAW, NTopic::ECodec::ZSTD, NTopic::ECodec::GZIP};
}

} // namespace NYdb::NConsoleClient
