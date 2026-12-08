#pragma once

#include "datashard_user_table.h"

#include <ydb/core/change_exchange/cdc_compression.h>

namespace NKikimrClient {
    class TPersQueuePartitionRequest_TCmdWrite;
}

namespace NKikimr::NChangeExchange {
    class IChangeRecord;
}

namespace NKikimr::NDataShard {

// Fast zstd strategy used when a stream does not set a level. 0 means unset.
using NChangeExchange::DefaultCdcZstdCompressionLevel;

// Same value as TDataShardConfig::CdcZstdMinPayloadBytes. Used when the
// process has no actor app data, such as a serializer unit test.
// A non-zero DataShardControls.CdcZstdMinPayloadBytes immediate control
// overrides the startup config on the next record.
inline constexpr ui64 DefaultCdcZstdMinPayloadBytes = 200;

class TChangeRecord;

class IChangeRecordSerializer {
protected:
    using TCmdWrite = NKikimrClient::TPersQueuePartitionRequest_TCmdWrite;

public:
    virtual ~IChangeRecordSerializer() = default;
    virtual void Serialize(TCmdWrite& cmd, const TChangeRecord& record) = 0;
    virtual TString DebugString(const TChangeRecord& record) = 0;

    void Serialize(TCmdWrite& cmd, const NChangeExchange::IChangeRecord& record);
};

struct TChangeRecordSerializerOpts {
    TUserTable::TCdcStream::EFormat StreamFormat = NKikimrSchemeOp::ECdcStreamFormatInvalid;
    TUserTable::TCdcStream::EMode StreamMode = NKikimrSchemeOp::ECdcStreamModeInvalid;
    TString AwsRegion;
    bool VirtualTimestamps = false;
    ui64 ShardId = 0;
    bool Debug = false;
    bool UserSIDs = false;
    bool TraceIds = false;
    TUserTable::TCdcStream::ECompression Compression = NKikimrSchemeOp::ECdcStreamCompressionNone;
    i32 CompressionLevel = 0;
    bool WriteRowKeys = false;

    static TChangeRecordSerializerOpts DebugOpts();
};

IChangeRecordSerializer* CreateChangeRecordSerializer(const TChangeRecordSerializerOpts& opts);
IChangeRecordSerializer* CreateChangeRecordDebugSerializer();

}
