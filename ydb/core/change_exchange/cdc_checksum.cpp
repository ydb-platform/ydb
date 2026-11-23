#include "cdc_checksum.h"

#include <ydb/library/table_digest/aggregate.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>
#include <ydb/public/api/protos/ydb_issue_message.pb.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

namespace NKikimr::NChangeExchange {

bool IsCdcChecksum(const NJson::TJsonValue& json) {
    return json.Has("checksum_checkpoint") || json.Has("checksum_result");
}

namespace {

NJson::TJsonValue SerializeMetadata(const NKikimrChangeExchange::TCdcChecksumMetadata& metadata) {
    NJson::TJsonValue value;
    value["ts"].AppendValue(metadata.GetSnapshotStep());
    value["ts"].AppendValue(metadata.GetSnapshotTxId());
    value["algorithm"] = metadata.GetAlgorithm();
    value["algorithm_version"] = metadata.GetAlgorithmVersion();
    return value;
}

TMaybe<NYql::NDigest::EAlgorithm> ParseMetadata(const NJson::TJsonValue& value, NKikimrChangeExchange::TCdcChecksumMetadata& metadata) {
    const auto& timestamp = value["ts"];
    if (!value.IsMap() || !value["algorithm"].IsString() || !value["algorithm_version"].IsUInteger() ||
        value["algorithm_version"].GetUInteger() != 1 || !timestamp.IsArray() || timestamp.GetArray().size() != 2 ||
        !timestamp[0].IsUInteger() || !timestamp[1].IsUInteger() || !timestamp[0].GetUInteger() || !timestamp[1].GetUInteger()) {
        return Nothing();
    }
    const auto& name = value["algorithm"].GetString();
    const auto algorithm = NYql::NDigest::TryParseAlgorithm(name);
    if (algorithm) {
        metadata.SetSnapshotStep(timestamp[0].GetUInteger());
        metadata.SetSnapshotTxId(timestamp[1].GetUInteger());
        metadata.SetAlgorithm(name);
        metadata.SetAlgorithmVersion(1);
    }
    return algorithm;
}

}   // namespace

NJson::TJsonValue SerializeCdcChecksum(const NKikimrChangeExchange::TCdcChecksumCheckpoint& checkpoint) {
    NJson::TJsonValue json;
    auto& value = json["checksum_checkpoint"];
    value = SerializeMetadata(checkpoint.GetMeta());
    value["partition_count"] = checkpoint.GetPartitionCount();
    return json;
}

NJson::TJsonValue SerializeCdcChecksum(const NKikimrChangeExchange::TCdcChecksumResult& result) {
    NJson::TJsonValue json;
    auto& value = json["checksum_result"];
    value = SerializeMetadata(result.GetMeta());
    value["status"] = Ydb::StatusIds::StatusCode_Name(result.GetStatus());
    for (const auto& issue : result.GetIssues()) {
        value["issues"].AppendValue(issue.message());
    }
    if (result.GetStatus() == Ydb::StatusIds::SUCCESS) {
        value["row_count"] = result.GetChecksum().row_count();
        value["hash"] = result.GetChecksum().hash();
    }
    return json;
}

bool ParseCdcChecksum(const NJson::TJsonValue& json, NKikimrChangeExchange::TCdcChecksumCheckpoint& checkpoint) {
    checkpoint.Clear();
    const auto& value = json["checksum_checkpoint"];
    const auto& count = value["partition_count"];
    if (json.Has("checksum_result") || !count.IsUInteger() || !count.GetUInteger() || count.GetUInteger() > Max<ui32>() ||
        !ParseMetadata(value, *checkpoint.MutableMeta())) {
        return false;
    }
    checkpoint.SetPartitionCount(count.GetUInteger());
    return true;
}

bool ParseCdcChecksum(const NJson::TJsonValue& json, NKikimrChangeExchange::TCdcChecksumResult& result) {
    result.Clear();
    const auto& value = json["checksum_result"];
    const auto algorithm = ParseMetadata(value, *result.MutableMeta());
    Ydb::StatusIds::StatusCode status;
    if (json.Has("checksum_checkpoint") || !algorithm || !value["status"].IsString() ||
        !Ydb::StatusIds::StatusCode_Parse(value["status"].GetString(), &status) || status == Ydb::StatusIds::STATUS_CODE_UNSPECIFIED) {
        return false;
    }
    result.SetStatus(status);
    if (value.Has("issues")) {
        if (!value["issues"].IsArray()) {
            return false;
        }
        for (const auto& issue : value["issues"].GetArray()) {
            if (!issue.IsString()) {
                return false;
            }
            result.AddIssues()->set_message(issue.GetString());
        }
    }
    if (status == Ydb::StatusIds::SUCCESS) {
        if (!value["row_count"].IsUInteger() || !value["hash"].IsString() ||
            !NYql::NDigest::IsValidHexDigest(*algorithm, value["hash"].GetString())) {
            return false;
        }
        result.MutableChecksum()->set_row_count(value["row_count"].GetUInteger());
        result.MutableChecksum()->set_hash(value["hash"].GetString());
    }
    return true;
}
}
