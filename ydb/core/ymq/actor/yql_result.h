#pragma once

#include <ydb/core/kqp/common/events/events.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/result/result.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/value/value.h>

#include <util/generic/string.h>
#include <util/string/builder.h>

namespace NKikimr::NSQS {

inline TString YqlIssuesToString(const NKqp::TEvKqp::TEvQueryResponse& ev) {
    TStringBuilder out;
    out << "status=" << Ydb::StatusIds::StatusCode_Name(ev.Record.GetYdbStatus());
    for (const auto& issue : ev.Record.GetResponse().GetQueryIssues()) {
        out << "; " << issue.message();
    }
    return out;
}

inline NYdb::TResultSetParser YqlResultSet(const NKikimrKqp::TEvQueryResponse& record, size_t index = 0) {
    const auto& response = record.GetResponse();
    Y_ABORT_UNLESS(index < response.YdbResultsSize());
    return NYdb::TResultSetParser(response.GetYdbResults(index));
}

inline NYdb::TResultSetParser YqlResultSet(const NKqp::TEvKqp::TEvQueryResponse& ev, size_t index = 0) {
    return YqlResultSet(ev.Record, index);
}

inline bool YqlHasRows(const NKikimrKqp::TEvQueryResponse& record, size_t index = 0) {
    const auto& response = record.GetResponse();
    if (index >= response.YdbResultsSize()) {
        return false;
    }
    return NYdb::TResultSet(response.GetYdbResults(index)).RowsCount() > 0;
}

inline size_t YqlLastResultIndex(const NKikimrKqp::TEvQueryResponse& record) {
    const auto size = record.GetResponse().YdbResultsSize();
    return size ? size - 1 : 0;
}

inline bool YqlResultTruncated(const NKikimrKqp::TEvQueryResponse& record, size_t index = 0) {
    const auto& response = record.GetResponse();
    if (index >= response.YdbResultsSize()) {
        return false;
    }
    return response.GetYdbResults(index).truncated();
}

inline ui64 YqlReadBatchSize(ui64 batchSize) {
    return batchSize ? batchSize : 1000;
}

inline bool YqlIsOptional(const NYdb::TValueParser& parser) {
    return parser.GetKind() == NYdb::TTypeParser::ETypeKind::Optional;
}

inline bool YqlBool(NYdb::TValueParser& parser) {
    if (YqlIsOptional(parser)) {
        return parser.GetOptionalBool().value_or(false);
    }
    return parser.GetBool();
}

inline ui64 YqlUint64(NYdb::TValueParser& parser) {
    if (YqlIsOptional(parser)) {
        return parser.GetOptionalUint64().value_or(0);
    }
    return parser.GetUint64();
}

inline ui32 YqlUint32(NYdb::TValueParser& parser) {
    if (YqlIsOptional(parser)) {
        return parser.GetOptionalUint32().value_or(0);
    }
    return parser.GetUint32();
}

inline TString YqlUtf8(NYdb::TValueParser& parser) {
    if (YqlIsOptional(parser)) {
        return parser.GetOptionalUtf8().value_or("");
    }
    return TString(parser.GetUtf8());
}

inline TString YqlString(NYdb::TValueParser& parser) {
    if (YqlIsOptional(parser)) {
        return parser.GetOptionalString().value_or("");
    }
    return TString(parser.GetString());
}

} // namespace NKikimr::NSQS
