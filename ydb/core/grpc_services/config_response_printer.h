#pragma once

#include <ydb/library/protobuf_printer/security_printer.h>
#include <ydb/public/api/protos/ydb_issue_message.pb.h>
#include <ydb/public/api/protos/ydb_operation.pb.h>

namespace NKikimr::NGRpcService {

template <typename TResponse>
class TConfigOperationResponsePrinter : public TSecurityTextFormatPrinterBase {
public:
    TConfigOperationResponsePrinter()
        : TSecurityTextFormatPrinterBase(TResponse::descriptor(), [](const auto* desc, const auto* field) {
            // Config results are packed in Any, whose bytes bypass the annotations on the result type.
            // Issue messages can contain values quoted by config parsers and validators.
            using TOperation = Ydb::Operations::Operation;
            using TIssue = Ydb::Issue::IssueMessage;
            return IsSensitive(desc, field)
                || (desc == TOperation::descriptor() && field->number() == TOperation::kResultFieldNumber)
                || (desc == TIssue::descriptor() && field->number() == TIssue::kMessageFieldNumber);
        })
    {
        SetHideUnknownFields(true);
    }
};

} // namespace NKikimr::NGRpcService
