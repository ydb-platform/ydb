#pragma once

#include <ydb/core/formats/arrow/accessor/abstract/constructor.h>

#include <ydb/library/conclusion/result.h>
#include <ydb/library/formats/arrow/protos/accessor.pb.h>

#include <util/generic/strbuf.h>
#include <util/system/types.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns::NV2 {

struct TPayloadRange {
    ui32 Offset = 0;
    ui32 Size = 0;
};

class TSubColumnPayloadHeader {
private:
    NKikimrArrowAccessorProto::TSubColumnPayloadHeader Proto;
    TPayloadRange BodyRange;

    TSubColumnPayloadHeader() = default;

public:
    static TConclusion<TSubColumnPayloadHeader> ReadHeader(TStringBuf prefix, ui32 payloadSize, ui32 recordsCount);

    TConstructorContainer BuildAccessorConstructor() const;
    std::shared_ptr<IAdditionalAccessorData> BuildAdditionalAccessorData() const;

    const NKikimrArrowAccessorProto::TSubColumnPayloadHeader& GetProto() const {
        return Proto;
    }

    const TPayloadRange& GetBodyRange() const {
        return BodyRange;
    }
};

class TOthersPayloadHeader {
private:
    NKikimrArrowAccessorProto::TOthersPayloadHeader Proto;
    TPayloadRange RecordIndicesRange;
    TPayloadRange KeysRange;
    TPayloadRange ValuesRange;

    TOthersPayloadHeader() = default;

public:
    static TConclusion<TOthersPayloadHeader> ReadHeader(TStringBuf prefix, ui32 payloadSize, ui32 recordsCount, ui32 pathsCount);

    const NKikimrArrowAccessorProto::TOthersPayloadHeader& GetProto() const {
        return Proto;
    }

    const TPayloadRange& GetRecordIndicesRange() const {
        return RecordIndicesRange;
    }

    const TPayloadRange& GetKeysRange() const {
        return KeysRange;
    }

    const TPayloadRange& GetValuesRange() const {
        return ValuesRange;
    }

    TPayloadRange GetBodyRange() const {
        return { RecordIndicesRange.Offset, ValuesRange.Offset - RecordIndicesRange.Offset + ValuesRange.Size };
    }
};

}
