#pragma once

namespace NKafka {
class IKafkaBatchCompressionObserver;
}

namespace NYdb::inline Dev::NTopic {

struct TWriteBlockCompression;

void CompressKafkaWriteBlock(TWriteBlockCompression& context, NKafka::IKafkaBatchCompressionObserver* observer);

} // namespace NYdb::NTopic
