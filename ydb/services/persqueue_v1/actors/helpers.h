#pragma once

#include <ydb/core/base/defs.h>
#include <ydb/public/api/protos/ydb_persqueue_v1.pb.h>
#include <ydb/public/api/protos/ydb_topic.pb.h>
#include <ydb/core/persqueue/writer/source_id_encoding.h>
#include <ydb/services/lib/actors/type_definitions.h>
#include <ydb/services/lib/sharding/sharding.h>

#include <util/generic/size_literals.h>

namespace NKikimr::NGRpcProxy::V1 {

// Distinguishes shared PQv1 / Topic API implementations.
enum class EProtocol {
    PQv1,
    Topic,
};

static constexpr ui64 READ_BLOCK_SIZE = 8_KB; // metering

using namespace Ydb;

bool HasMessages(const PersQueue::V1::MigrationStreamingReadServerMessage::DataBatch& data);

bool HasMessages(const Topic::StreamReadMessage::ReadResponse& data);

TString CleanupCounterValueString(const TString& value);
TString DropUserAgentSuffix(const TString& userAgent);
TString FormatReadSessionTopics(const THashMap<TString, TTopicHolder::TPtr>& topics);

}
