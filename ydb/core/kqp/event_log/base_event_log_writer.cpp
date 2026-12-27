#include "base_event_log_writer.h"

#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/struct_log/text_writer.h>

#include <util/charset/utf8.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/record_batch.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/type.h>

#define YDB_LOG_THIS_FILE_COMPONENT KQP_COLUMNSHARD_LOG

namespace NKikimr::NKqp::NEventLog {

TString TBaseEventLogWriter::ConvertToUTF8(const TString& value) {
    if (IsUtf(value)) {
        return value;
    }

    TStringStream result;
    const auto* begin = reinterpret_cast<const unsigned char*>(value.data());
    const auto* end = begin + value.size();
    const unsigned char* p = begin;
    while (p < end) {
        size_t runeLen = 0;
        const RECODE_RESULT decodeResult = GetUTF8CharLen(runeLen, p, end);
        if (decodeResult == RECODE_OK && runeLen > 0) {
            result.Write(reinterpret_cast<const char*>(p), runeLen);
            p += runeLen;
            continue;
        }

        const unsigned char byte = *p;
        result << "\\x" << HexDigit(byte >> 4) << HexDigit(byte & 0x0f);
        ++p;
    }
    return result.Str();
}

TBaseEventLogWriter::TBaseEventLogWriter(
    TVector<std::shared_ptr<TEventLogColumn>>&& columns,
    ui32 maxBatchSize,
    const TDuration& flushInterval,
    TFilterFunction filter,
    TMessageTextFunction messageTextWriter)
    : Columns(std::move(columns)),
    MaxBatchSize(maxBatchSize),
    FlushInterval(flushInterval),
    Filter(std::move(filter)),
    MessageTextWriter(std::move(messageTextWriter))
{
    for (std::size_t i = 0; i < Columns.size(); ++i) {
        ErrorColumn = std::dynamic_pointer_cast<TDBLogMessageErrorColumn>(Columns[i]);
        if (ErrorColumn != nullptr) {
            ErrorColumnIndex = i;
            break;
        }
    }
}

void TBaseEventLogWriter::Write(const NActors::NStructuredLog::TLogMessage& message) {
    auto stateKind = State.load().Kind;
    if (stateKind == TStateKind::StorageCreateError ||
        stateKind == TStateKind::StorageStructureChanged ||
        stateKind == TStateKind::Stop) {
        return;
    }

    if (!Filter(message)) {
        return;
    }

    NActors::NStructuredLog::TLogMessage messageToWrite = message;
    if (MessageTextWriter) {
        messageToWrite.TextMessage = MessageTextWriter(message);
    }

    if (CheckFlushActorCreate) {
        if (FlushInterval) {
            NActors::TActivationContext::Register(
                new TBaseEventLogAutoFlushActor(shared_from_this(), FlushInterval));
        }
        CheckFlushActorCreate = false;
    }

    std::lock_guard<std::recursive_mutex> guard(BatchMutex);

    if (CurrentBatchSize >= MaxBatchSize) {
        DropRecordCount++;
        return;
    }

    TStringBuilder columnWriteErrors;
    for (std::size_t i = 0; i < Columns.size(); ++i) {
        if (ErrorColumnIndex.has_value() && ErrorColumnIndex.value() == i) {
            continue;
        }

        const auto& column = Columns[i];
        auto beforeCount = column->GetBuilderValueCount();
        auto result = column->Write(messageToWrite);
        TStringBuilder errorText;

        switch (result.Kind) {
            case TEventLogColumn::TWriteResultKind::Success:
                break;
            case TEventLogColumn::TWriteResultKind::DummyValueInsteadOfNull:
                errorText << "Dummy \"" << column->Name << "\" instead of null";
                break;
            case TEventLogColumn::TWriteResultKind::DummyValueInsteadOfCastError:
                errorText << "Dummy \"" << column->Name << "\" instead of not casted value "
                          << ConvertToUTF8(TTextWriter::EscapeFieldValue(result.Value));
                break;
            case TEventLogColumn::TWriteResultKind::NullInsteadOfCastError:
                errorText << "Null \"" << column->Name << "\" instead of not casted value "
                          << ConvertToUTF8(TTextWriter::EscapeFieldValue(result.Value));
                break;
            case TEventLogColumn::TWriteResultKind::IncompleteWrite:
                errorText << "Incomplete write \"" << column->Name << "\" "
                          << ConvertToUTF8(TTextWriter::EscapeFieldValue(result.Value));
                break;
            case TEventLogColumn::TWriteResultKind::ArrowError:
                if (!column->WriteDummyValue()) {
                    YDB_LOG_ERROR("Arrow data write error occurs. Error writing dummy value too");
                }
                if (column->Settings.IsNotNull) {
                    errorText << "Dummy \"" << column->Name << "\" due to internal write error";
                } else {
                    errorText << "Null \"" << column->Name << "\" due to internal write error";
                }
                break;
            case TEventLogColumn::TWriteResultKind::NotUtf8String:
                if (!column->WriteDummyValue()) {
                    YDB_LOG_ERROR("Not UTF-8 string write error occurs. Error writing dummy value too");
                }
                if (column->Settings.IsNotNull) {
                    errorText << "Dummy \"" << column->Name << "\" due to not valid UTF-8 string";
                } else {
                    errorText << "Null \"" << column->Name << "\" due to not valid UTF-8 string";
                }
                break;
            case TEventLogColumn::TWriteResultKind::UnknownError:
                break;
        }

        auto afterCount = column->GetBuilderValueCount();
        if (beforeCount + 1 != afterCount) {
            errorText << "Dummy \"" << column->Name << "\" due to unknown problem";

            auto add = column->WriteDummyValue();
            afterCount = column->GetBuilderValueCount();
            if (!add || beforeCount + 1 != afterCount) {
                YDB_LOG_ERROR("Unknown error on column write. Cancel whole batch");
                ResetColumns();
            }
        }

        if (!errorText.empty()) {
            if (!columnWriteErrors.empty()) {
                columnWriteErrors << "; ";
            }
            columnWriteErrors << errorText;
        }
    }

    if (ErrorColumn != nullptr) {
        auto beforeCount = ErrorColumn->GetBuilderValueCount();
        ErrorColumn->Write(columnWriteErrors);
        auto afterCount = ErrorColumn->GetBuilderValueCount();
        if (beforeCount + 1 != afterCount) {
            YDB_LOG_ERROR("Unknown error on error column write. Cancel whole batch");
            ResetColumns();
        }
    }
    CurrentBatchSize++;
}

void TBaseEventLogWriter::Flush() {
    // Check state
    TState oldState = State.load();
    if (oldState.Kind == TStateKind::StorageCreateError ||
        oldState.Kind == TStateKind::StorageStructureChanged ||
        oldState.Kind == TStateKind::Stop) {
        return ;
    }

    // Check need to create storage
    TState newState = oldState;
    oldState.Kind = TStateKind::Started;
    newState.Kind = TStateKind::StorageCreating;
    if (State.compare_exchange_strong(oldState, newState)) {
        CreateOrUpdateStorage();
        return;
    }

    // If storage should be created
    if (State.load().Kind != TStateKind::Working) {
        return;
    }

    auto value = DropRecordCount.load();
    while (value != 0) {
        if (DropRecordCount.compare_exchange_strong(value, 0)) {
            YDB_LOG_ERROR("Event writer drop records",
                {"count", value});
            break;
        }
    }

    auto batch = CreateCurrentBatch();
    if (batch != nullptr) {
        WriteBatch(batch);
    }
}

void TBaseEventLogWriter::ResetColumns() {
    std::lock_guard<std::recursive_mutex> guard(BatchMutex);
    for (auto& column : Columns) {
        column->Reset();
    }
    CurrentBatchSize = 0;
}

std::shared_ptr<arrow::RecordBatch> TBaseEventLogWriter::CreateCurrentBatch() {
    std::lock_guard<std::recursive_mutex> guard(BatchMutex);
    if (CurrentBatchSize == 0) {
        return nullptr;
    }
    std::vector<std::shared_ptr<arrow::Field>> fields;
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    for (auto& column : Columns) {
        auto array = column->MakeArray();
        if (array != nullptr) {
            fields.emplace_back(column->MakeArrowField());
            arrays.push_back(array);
        }
    }
    auto schema = std::make_shared<arrow::Schema>(std::move(fields));
    auto batch = arrow::RecordBatch::Make(schema, CurrentBatchSize, arrays);
    CurrentBatchSize = 0;
    return batch;
}

TBaseEventLogAutoFlushActor::TBaseEventLogAutoFlushActor(
    std::shared_ptr<TBaseEventLogWriter> writer,
    TDuration flushInterval,
    bool once)
    : Writer(std::move(writer))
    , FlushInterval(flushInterval)
    , Once(once)
{
}

void TBaseEventLogAutoFlushActor::Bootstrap() {
    Become(&TThis::StateWork);
    ScheduleNextFlush();
}

void TBaseEventLogAutoFlushActor::ScheduleNextFlush() {
    if (FlushInterval > TDuration::Zero()) {
        Schedule(FlushInterval, new NActors::TEvents::TEvWakeup());
    }
}

void TBaseEventLogAutoFlushActor::HandleWakeup(NActors::TEvents::TEvWakeup::TPtr&, const NActors::TActorContext&) {
    if (Writer) {
        if (Writer->GetCurrentBatchSize() > 0) {
            Writer->Flush();
        }

        if (Writer->IsAlive() && !Once) {
            ScheduleNextFlush();
        } else {
            PassAway();
        }
    } else {
        PassAway();
    }
}

} // namespace NKikimr::NKqp::NEventLog
