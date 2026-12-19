#include "global.h"

#include <util/string/builder.h>

#include <algorithm>
#include <vector>

TString NKikimr::TEvPersQueue::TEvRequest::GetSerializationDiagnostics() const
{
    // Only schema names and aggregates are safe to log. Never include request contents.
    TStringBuilder out;
    out << "pqPartitionRequest=" << Record.HasPartitionRequest()
        << " pqMetaRequest=" << Record.HasMetaRequest()
        << " pqFetchRequest=" << Record.HasFetchRequest();
    if (!Record.HasPartitionRequest()) {
        return out;
    }

    const auto& partition = Record.GetPartitionRequest();
    if (partition.HasPartition()) {
        out << " partition=" << partition.GetPartition();
    }
    std::vector<const google::protobuf::FieldDescriptor*> fields;
    partition.GetReflection()->ListFields(partition, &fields);
    for (const auto* field : fields) {
        if (TStringBuf(field->name()).StartsWith("Cmd")) {
            out << " " << field->name() << "="
                << (field->is_repeated() ? partition.GetReflection()->FieldSize(partition, field) : 1);
        }
    }

    if (partition.CmdWriteSize()) {
        ui64 dataBytes = 0;
        size_t maxDataBytes = 0;
        ui64 batchBytes = 0;
        ui64 batches = 0;
        ui64 messages = 0;
        ui64 sourceIdBytes = 0;
        ui64 kafkaWrites = 0;
        ui64 maxBatchBytes = 0;
        ui64 parts = 0;
        ui64 keyBytes = 0;
        for (const auto& write : partition.GetCmdWrite()) {
            const size_t size = write.GetData().size();
            dataBytes += size;
            maxDataBytes = std::max(maxDataBytes, size);
            if (write.GetIsBatch()) {
                ++batches;
                batchBytes += size;
                maxBatchBytes = std::max<ui64>(maxBatchBytes, size);
            }
            messages += write.GetLogicalMessageCount();
            sourceIdBytes += write.GetSourceId().size();
            kafkaWrites += write.GetEnableKafkaDeduplication();
            parts += write.HasPartNo();
            keyBytes += write.GetPartitionKey().size();
            for (const auto& key : write.GetPartitionKeys()) {
                keyBytes += key.GetKey().size();
            }
        }
        out << " dataBytes=" << dataBytes << " maxDataBytes=" << maxDataBytes
            << " batches=" << batches << " batchBytes=" << batchBytes
            << " logicalMessages=" << messages << " multipartWrites=" << parts
            << " partitionKeyBytes=" << keyBytes
            << " sourceIdBytes=" << sourceIdBytes << " kafkaDedupWrites=" << kafkaWrites
            << " maxBatchBytes=" << maxBatchBytes;
    }
    return out;
}
