#pragma once

#include "hide_field_printer.h"
#include <ydb/public/api/protos/annotations/sensitive.pb.h>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>
#include <google/protobuf/text_format.h>

#include <util/generic/set.h>

namespace NKikimr {

class TSecurityTextFormatPrinterBase : public google::protobuf::TextFormat::Printer {
public:
    using THideField = bool (*)(const google::protobuf::Descriptor*, const google::protobuf::FieldDescriptor*);

    static bool IsSensitive(const google::protobuf::Descriptor*, const google::protobuf::FieldDescriptor* field) {
        const auto& options = field->options();
        return options.GetExtension(Ydb::sensitive);
    }

    TSecurityTextFormatPrinterBase(const google::protobuf::Descriptor* desc, THideField hideField = &TSecurityTextFormatPrinterBase::IsSensitive) {
        TSet<std::pair<TString, int>> visited;
        Walk(desc, visited, hideField);
    }

    void Walk(const google::protobuf::Descriptor* desc, TSet<std::pair<TString, int>>& visited, THideField hideField) {
        if (!desc || visited.contains(std::pair<TString, int>{desc->full_name(), desc->index()})) {
            return;
        }
        visited.insert({desc->full_name(), desc->index()});
        for (int i = 0; i < desc->field_count(); i++) {
            const auto field = desc->field(i);
            if (hideField && hideField(desc, field)) {
                RegisterFieldValuePrinter(field, new THideFieldValuePrinter());
            }
            Walk(field->message_type(), visited, hideField);
        }
    }
};

template<typename TMsg>
class TSecurityTextFormatPrinter : public TSecurityTextFormatPrinterBase {
public:
    explicit TSecurityTextFormatPrinter(bool singleLine = false, bool hideUnknown = false)
        : TSecurityTextFormatPrinterBase(TMsg::descriptor())
    {
        SetSingleLineMode(singleLine);
        SetHideUnknownFields(hideUnknown);
    }
};

TString SecureDebugString(const google::protobuf::Message& message);
TString SecureDebugStringMultiline(const google::protobuf::Message& message);

// Clears populated fields annotated with Ydb.sensitive. Opaque payloads are handled by the caller.
void ClearSensitiveFields(google::protobuf::Message& message, bool discardUnknownFields = false);

template <typename TMsg, bool HideUnknown = false>
inline TString SecureDebugString(const TMsg& message) {
    static const TSecurityTextFormatPrinter<TMsg> printer(/*singleLine=*/true, HideUnknown);
    TString result;
    printer.PrintToString(message, &result);
    return result;
}

template <typename TMsg>
inline TString SecureDebugStringMultiline(const TMsg& message) {
    static const TSecurityTextFormatPrinter<TMsg> printer;
    TString result;
    printer.PrintToString(message, &result);
    return result;
}

} // namespace NKikimr
