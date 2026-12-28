#include "persqueue_utils.h"
#include "fill_batched_data_offset.h"

#include <ydb/core/base/path.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/core/protos/msgbus_pq.pb.h>

#include <yql/essentials/public/issue/protos/issue_severity.pb.h>
#include <ydb/public/api/protos/ydb_issue_message.pb.h>
#include <ydb/public/api/protos/ydb_persqueue_v1.pb.h>
#include <ydb/public/api/protos/ydb_topic.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/codecs.h>

#include <google/protobuf/util/time_util.h>

#include <library/cpp/string_utils/base64/base64.h>
#include <util/charset/utf8.h>
#include <ydb/library/actors/core/log.h>

namespace NKikimr::NGRpcProxy::V1 {

TAclWrapper::TAclWrapper(THolder<NACLib::TSecurityObject> acl)
    : AclOldSchemeCache(std::move(acl))
{
    YDB_LOG_ENSURE(AclOldSchemeCache);
}

TAclWrapper::TAclWrapper(TIntrusivePtr<TSecurityObject> acl)
    : AclNewSchemeCache(std::move(acl))
{
    YDB_LOG_ENSURE(AclNewSchemeCache);
}

bool TAclWrapper::CheckAccess(NACLib::EAccessRights rights, const NACLib::TUserToken& userToken) {
    if (AclOldSchemeCache) {
        return AclOldSchemeCache->CheckAccess(rights, userToken);
    } else {
        return AclNewSchemeCache->CheckAccess(rights, userToken);
    }
}

using namespace NSchemeCache;

TProcessingResult ProcessMetaCacheTopicResponse(const TSchemeCacheNavigate::TEntry& entry) {
    auto fullPath = JoinPath(entry.Path);
    const auto& topicName = entry.Path.empty() ? fullPath : entry.Path.back();
    switch (entry.Status) {
        case TSchemeCacheNavigate::EStatus::RootUnknown : {
            return TProcessingResult {
                    Ydb::PersQueue::ErrorCode::ErrorCode::BAD_REQUEST,
                    Sprintf("path '%s' has unknown/invalid root prefix '%s', Marker# PQ14",
                            fullPath.c_str(), entry.Path.empty() ? "" : entry.Path[0].c_str()),
                    true
            };
        }
        case TSchemeCacheNavigate::EStatus::PathErrorUnknown: {
            return TProcessingResult {
                    Ydb::PersQueue::ErrorCode::ErrorCode::UNKNOWN_TOPIC,
                    Sprintf("no path '%s', Marker# PQ15", fullPath.c_str()),
                    true
            };
        }
        case TSchemeCacheNavigate::EStatus::Ok:
            break;
        default: {
            return TProcessingResult {
                    Ydb::PersQueue::ErrorCode::ErrorCode::ERROR,
                    Sprintf("topic '%s' describe error, Status# %s, Marker# PQ1",
                            topicName.c_str(), ToString(entry.Status).c_str()),
                    true
            };
        }
    }

    if (entry.Kind != TSchemeCacheNavigate::KindTopic) {
        return TProcessingResult {
                Ydb::PersQueue::ErrorCode::ErrorCode::UNKNOWN_TOPIC,
                Sprintf("item '%s' is not a topic, Marker# PQ13", fullPath.c_str()),
                true
        };
    }
    if (!entry.PQGroupInfo) {
        return TProcessingResult {
                Ydb::PersQueue::ErrorCode::ErrorCode::ERROR,
                Sprintf("topic '%s' describe error, reason: could not retrieve topic description, Marker# PQ99",
                        topicName.c_str()),
                true
        };
    }
    auto& description = entry.PQGroupInfo->Description;
    if (!description.HasBalancerTabletID() || description.GetBalancerTabletID() == 0) {
        return TProcessingResult {
                Ydb::PersQueue::ErrorCode::ErrorCode::UNKNOWN_TOPIC,
                Sprintf("topic '%s' has no balancer, Marker# PQ193", topicName.c_str()),
                true
        };
    }
    return {};
}

Ydb::StatusIds::StatusCode ConvertPersQueueInternalCodeToStatus(const Ydb::PersQueue::ErrorCode::ErrorCode code) {

    using namespace Ydb::PersQueue::ErrorCode;

    switch(code) {
        case OK :
            return Ydb::StatusIds::SUCCESS;
        case INITIALIZING:
        case CLUSTER_DISABLED:
        case TABLET_PIPE_DISCONNECTED:
            return Ydb::StatusIds::UNAVAILABLE;
        case PREFERRED_CLUSTER_MISMATCHED:
        case SOURCEID_DELETED:
            return Ydb::StatusIds::ABORTED;
        case OVERLOAD:
        case WRITE_ERROR_PARTITION_IS_FULL:
        case WRITE_ERROR_PARTITION_INACTIVE:
        case WRITE_ERROR_DISK_IS_FULL:
            return Ydb::StatusIds::OVERLOADED;
        case BAD_REQUEST:
        case WRITE_ERROR_BAD_OFFSET:
        case READ_ERROR_TOO_SMALL_OFFSET:
        case READ_ERROR_TOO_BIG_OFFSET:
        case SET_OFFSET_ERROR_COMMIT_TO_FUTURE:
        case SET_OFFSET_ERROR_COMMIT_TO_PAST:
        case UNKNOWN_READ_RULE:
            return Ydb::StatusIds::BAD_REQUEST;
        case WRONG_COOKIE:
        case CREATE_SESSION_ALREADY_LOCKED:
        case DELETE_SESSION_NO_SESSION:
        case READ_ERROR_NO_SESSION:
            return Ydb::StatusIds::SESSION_EXPIRED;
        case READ_NOT_DONE:
            return Ydb::StatusIds::INTERNAL_ERROR;
        case TABLET_IS_DROPPED:
        case UNKNOWN_TOPIC:
        case WRONG_PARTITION_NUMBER:
            return Ydb::StatusIds::SCHEME_ERROR;
        case ACCESS_DENIED:
            return Ydb::StatusIds::UNAUTHORIZED;
        case ERROR:
            return Ydb::StatusIds::UNAVAILABLE;
        case UNKNOWN_TXID:
            return Ydb::StatusIds::NOT_FOUND;
        case PRECONDITION_FAILED:
            return Ydb::StatusIds::PRECONDITION_FAILED;
        default:
            return Ydb::StatusIds::STATUS_CODE_UNSPECIFIED;
    }
}

Ydb::StatusIds::StatusCode ConvertPersQueueInternalCodeToStatus(const NPersQueue::NErrorCode::EErrorCode code)
{
    return ConvertPersQueueInternalCodeToStatus(ConvertOldCode(code));
}

Ydb::PersQueue::ErrorCode::ErrorCode ConvertOldCode(const NPersQueue::NErrorCode::EErrorCode code)
{
    if (code == NPersQueue::NErrorCode::OK)
        return Ydb::PersQueue::ErrorCode::OK;
    return Ydb::PersQueue::ErrorCode::ErrorCode(code + 500000);
}

void FillIssue(Ydb::Issue::IssueMessage* issue, const Ydb::PersQueue::ErrorCode::ErrorCode errorCode, const TString& errorReason) {
    issue->set_message(errorReason);
    issue->set_severity(NYql::TSeverityIds::S_ERROR);
    issue->set_issue_code(errorCode);
}

Ydb::PersQueue::ErrorCode::ErrorCode ConvertNavigateStatus(NSchemeCache::TSchemeCacheNavigate::EStatus status) {
    switch(status) {
        case NSchemeCache::TSchemeCacheNavigate::EStatus::Ok:
            return Ydb::PersQueue::ErrorCode::OK;
        case NSchemeCache::TSchemeCacheNavigate::EStatus::Unknown:
        case NSchemeCache::TSchemeCacheNavigate::EStatus::LookupError:
        case NSchemeCache::TSchemeCacheNavigate::EStatus::RedirectLookupError:
            return Ydb::PersQueue::ErrorCode::ERROR;
        case NSchemeCache::TSchemeCacheNavigate::EStatus::RootUnknown:
        case NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown:
        case NSchemeCache::TSchemeCacheNavigate::EStatus::PathNotTable:
        case NSchemeCache::TSchemeCacheNavigate::EStatus::PathNotPath:
        case NSchemeCache::TSchemeCacheNavigate::EStatus::TableCreationNotComplete:
            return Ydb::PersQueue::ErrorCode::UNKNOWN_TOPIC;
        case NSchemeCache::TSchemeCacheNavigate::EStatus::AccessDenied:
            return Ydb::PersQueue::ErrorCode::ACCESS_DENIED;
    }
}

void SetBatchSourceId(Ydb::PersQueue::V1::MigrationStreamingReadServerMessage_DataBatch_Batch* batch, TString value) {
    YDB_LOG_ENSURE(batch);
    batch->set_source_id(std::move(value));
}

void SetBatchSourceId(Ydb::Topic::StreamReadMessage_ReadResponse_Batch* batch, TString value) {
    YDB_LOG_ENSURE(batch);
    if (IsUtf(value)) {
        batch->set_producer_id(std::move(value));
    } else {
        TString encoded = Base64Encode(value);
        batch->set_producer_id(encoded);
        (*batch->mutable_write_session_meta())["_encoded_producer_id"] = encoded;
    }
}

void AddTopicReadResult(Ydb::Topic::StreamReadMessage_ReadResponse_Batch* batch,
                        const NKikimrClient::TCmdReadResult_TResult& result,
                        const NKikimrPQClient::TDataChunk& data) {
    if (NYdb::NTopic::IsBatchCodec(static_cast<NYdb::NTopic::ECodec>(batch->codec()))) {
        const ui64 messageCount = BatchedResultMessageCount(result.GetLogicalMessageCount());
        auto* encodedBatch = batch->add_encoded_batch();
        encodedBatch->set_uncompressed_size(result.GetUncompressedSize());
        encodedBatch->set_data(data.GetData());
        encodedBatch->set_messages_count(messageCount);
        *encodedBatch->mutable_created_at() =
            ::google::protobuf::util::TimeUtil::MillisecondsToTimestamp(result.GetCreateTimestampMS());
        auto* offsets = encodedBatch->mutable_offsets();
        offsets->set_start(result.GetOffset());
        offsets->set_end(result.GetOffset() + messageCount);
        return;
    }

    auto* message = batch->add_message_data();
    message->set_seq_no(result.GetSeqNo());
    message->set_offset(result.GetOffset());
    message->set_data(data.GetData());
    message->set_uncompressed_size(result.GetUncompressedSize());
    *message->mutable_created_at() =
        ::google::protobuf::util::TimeUtil::MillisecondsToTimestamp(result.GetCreateTimestampMS());
    message->set_message_group_id(batch->producer_id());
    *message->mutable_metadata_items() = data.GetMessageMeta();
}

} // namespace NKikimr::NGRpcProxy::V1

