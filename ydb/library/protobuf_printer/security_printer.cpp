#include "security_printer.h"

#include <google/protobuf/unknown_field_set.h>

#include <vector>

namespace NKikimr {

namespace {

TString SecureDebugStringMessageImpl(const google::protobuf::Message& message, bool singleLine) {
    TString result;
    TSecurityTextFormatPrinterBase printer(message.GetDescriptor());
    printer.SetSingleLineMode(singleLine);
    printer.PrintToString(message, &result);
    return result;
}

} // namespace

TString SecureDebugString(const google::protobuf::Message& message) {
    return SecureDebugStringMessageImpl(message, true);
}

TString SecureDebugStringMultiline(const google::protobuf::Message& message) {
    return SecureDebugStringMessageImpl(message, false);
}

void ClearSensitiveFields(google::protobuf::Message& message, bool discardUnknownFields) {
    const auto* reflection = message.GetReflection();
    const auto* descriptor = message.GetDescriptor();
    std::vector<const google::protobuf::FieldDescriptor*> fields;
    reflection->ListFields(message, &fields);
    if (discardUnknownFields && !reflection->GetUnknownFields(message).empty()) {
        reflection->MutableUnknownFields(&message)->Clear();
    }
    for (const auto* field : fields) {
        if (TSecurityTextFormatPrinterBase::IsSensitive(descriptor, field)) {
            reflection->ClearField(&message, field);
        } else if (field->message_type()) {
            if (field->is_repeated()) {
                for (int i = 0, count = reflection->FieldSize(message, field); i < count; ++i) {
                    ClearSensitiveFields(*reflection->MutableRepeatedMessage(&message, field, i), discardUnknownFields);
                }
            } else {
                ClearSensitiveFields(*reflection->MutableMessage(&message, field), discardUnknownFields);
            }
        }
    }
}

} // namespace NKikimr
