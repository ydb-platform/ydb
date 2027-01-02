#include "flat_executor.h"

#include <ydb/core/base/appdata.h>

#include <yql/essentials/types/binary_json/read.h>
#include <yql/essentials/types/dynumber/dynumber.h>

#include <ydb/library/actors/protos/actors.pb.h>
#include <library/cpp/string_utils/base64/base64.h>
#include <algorithm>
#include <util/charset/utf8.h>
#include <util/charset/wide_specific.h>
#include <util/string/escape.h>
#include <library/cpp/html/pcdata/pcdata.h>

namespace NKikimr {
namespace NTabletFlatExecutor {

namespace {

static constexpr TDuration DbMonRequestTimeout = TDuration::Seconds(60);
static constexpr TStringBuf DbMonRequestDeadlineHeader = "x-ydb-monitoring-deadline-us";

TInstant GetDbMonRequestDeadline(const NMon::TEvRemoteHttpInfo::TPtr& event) {
    const TString deadlineUs = event->Get()->GetHeader(DbMonRequestDeadlineHeader);
    const ui64 deadlineValue = FromStringWithDefault<ui64>(deadlineUs);
    if (deadlineValue) {
        return TInstant::MicroSeconds(deadlineValue);
    }
    return TAppData::TimeProvider->Now() + DbMonRequestTimeout;
}

namespace N = NScheme::NTypeIds;
using TTableInfo = NTable::TScheme::TTableInfo;

constexpr ui32 MaxPageRows = 100;
constexpr ui32 MaxKeysPerTurn = 1024;
constexpr ui32 MaxInlineBytes = 1024;
constexpr ui64 PrechargeBytes = 1024 * 1024;
// Leave room for Base64 and type metadata on a full-size DataShard key.
constexpr size_t MaxCursorSize = 2 * 1024 * 1024;
constexpr size_t MaxManualKeyBytes = 1024 * 1024 + 1024; // DataShard write key limit.
constexpr size_t PageRowBytes = 2 * 1024 * 1024;

TStringBuf ReadParams(const NMon::TEvRemoteHttpInfo& request, TCgiParameters& cgi) {
    cgi = request.Cgi();
    if (request.GetMethod() != HTTP_METHOD_POST || !request.ExtendedQuery) {
        return {};
    }
    const auto& post = request.ExtendedQuery->GetPostParams();
    // Allow four escape characters per key byte plus form names, key markers and controls.
    if (post.size() > 1024) {
        return "POST form too large.";
    }
    size_t remaining = 4 * MaxManualKeyBytes + 16 * 1024;
    size_t keyBytes = 0;
    for (const auto& param : post) {
        const auto bytes = param.GetKey().size() + param.GetValue().size();
        if (bytes > remaining) {
            return "POST form too large.";
        }
        remaining -= bytes;
        if (param.GetKey() == "Key" || param.GetKey() == "KeyPart" ||
            (param.GetKey() == "EscapedKeyPart" && param.GetValue() != "\\N" && param.GetValue() != "\\E")) {
            keyBytes += param.GetValue().size();
        }
    }
    if (keyBytes > 4 * MaxManualKeyBytes) {
        return "Key too large.";
    }
    static constexpr TStringBuf fields[] = {
        "EscapedKeyPart",
        "TableID", "FollowerID", "MaxRows", "RowsOffset", "MaxString", "Key", "KeyPart", "Lookup",
        "At",
        "After", "Before", "TraceOffsetScan", "DisableOffsetScanPrecharge",
    };
    for (const auto& param : post) {
        if (std::ranges::find(fields, TStringBuf(param.GetKey())) != std::end(fields)) {
            cgi.emplace(param.GetKey(), param.GetValue());
        }
    }
    return {};
}

// The monitoring wrapper may serve HTML without a charset.
IOutputStream& RenderText(IOutputStream& out, TStringBuf text, bool escapeControls = false) {
    const auto html = EncodeHtmlPcdata(text);
    const auto* pos = reinterpret_cast<const unsigned char*>(html.data());
    const auto* end = pos + html.size();
    while (pos < end) {
        const auto* start = pos;
        while (pos < end && *pos < 128 && (!escapeControls || (*pos >= 32 && *pos != '\\'))) {
            ++pos;
        }
        out.Write(start, pos - start);
        if (pos < end) {
            wchar32 code;
            size_t len;
            SafeReadUTF8Char(code, len, pos, end);
            // HTML remaps numeric references in the C1 range to Windows-1252.
            if (code == '\\') {
                out << "\\\\";
            } else if (code < 0xA0) {
                out << (code < 32 ? "\\x" : "\\u00") << (code < 16 ? "0" : "") << IntToString<16>(ui32(code));
            } else {
                out << "&#" << ui32(code) << ";";
            }
            pos += len ? len : 1;
        }
    }
    return out;
}

TString KeyPrefix(const TTableInfo& table) {
    if (table.KeyColumns.empty()) {
        return {};
    }
    TStringBuilder prefix;
    prefix << table.Id << ':';
    for (auto id : table.KeyColumns) {
        const auto& column = table.Columns.at(id);
        if (column.IsSensitive) {
            return {};
        }
        prefix << id << '=' << NScheme::TypeName(column.PType, column.PTypeMod) << ';';
    }
    return Base64EncodeUrlNoPadding(prefix) + ".";
}

TString EncodeKey(const TString& prefix, TStringBuf key) {
    if (prefix.empty() || key.size() > MaxCursorSize) {
        return {};
    }
    TString encoded = prefix + Base64EncodeUrlNoPadding(key);
    return encoded.size() <= MaxCursorSize ? encoded : TString();
}

bool ValidKeyCell(const TCell& cell, NScheme::TTypeInfo type) {
    if (cell.IsNull()) {
        return true;
    }
    if (NScheme::HasUnexpectedValueSize(cell, type)) {
        return false;
    }
    switch (type.GetTypeId()) {
        case N::Bool: return cell.AsValue<ui8>() <= 1;
        case N::Utf8: return IsUtf(cell.AsBuf());
        case N::JsonDocument: return NBinaryJson::IsValidBinaryJson(cell.AsBuf());
        case N::DyNumber: return NDyNumber::IsValidDyNumber(cell.AsBuf());
        case N::Pg: return !NPg::PgNativeBinaryValidate(cell.AsBuf(), type.GetPgTypeDesc());
        default: return true;
    }
}

bool DecodeKey(const TTableInfo& table, const TString& prefix, TStringBuf token, TSerializedCellVec& key) {
    if (prefix.empty() || token.size() > MaxCursorSize || !token.SkipPrefix(prefix)) {
        return false;
    }
    try {
        if (!TSerializedCellVec::TryParse(Base64StrictDecodeUneven(token), key)) {
            return false;
        }
    } catch (const yexception&) {
        return false;
    }
    const auto cells = key.GetCells();
    if (cells.size() != table.KeyColumns.size() || TSerializedCellVec::SerializedSize(cells) != key.GetBuffer().size()) {
        return false;
    }
    for (size_t i = 0; i < cells.size(); ++i) {
        if (!ValidKeyCell(cells[i], table.Columns.at(table.KeyColumns[i]).PType)) {
            return false;
        }
    }
    return true;
}

void RenderControls(IOutputStream& out, const TTableInfo& table, const TCgiParameters& base, TConstArrayRef<TString> values, ui32 limit, bool allowResize) {
    out << "<div class='alert alert-info'><b>Live data.</b> Rows may change between pages.</div>"
        << "<form id='go-form' method='post' class='form-inline' data-query='" << base.QuotedPrint() << "'>";
    for (size_t i = 0; i < table.KeyColumns.size(); ++i) {
        const auto id = table.KeyColumns[i];
        const auto& column = table.Columns.at(id);
        const auto type = column.PType.GetTypeId();
        const bool string = type == N::String || type == N::Utf8;
        out << "<label for='key" << id << "'>" << EncodeHtmlPcdata(column.Name) << "</label> "
            << "<input class='form-control input-sm' type='" << (column.IsSensitive ? "password" : "text")
            << "' name='EscapedKeyPart'"
            << (string ? " placeholder='Text with C escapes'" : "")
            << " id='key" << id << "' value='";
        if (!column.IsSensitive && i < values.size()) {
            RenderText(out, values[i]);
        }
        out << "'> ";
    }
    out << "<button type='submit' class='btn btn-primary btn-sm' value='exact'>Find one row</button> "
           "<button type='submit' class='btn btn-default btn-sm' value='browse'>Browse from here</button>"
           " &nbsp; <label for='page-size'>Rows per page</label> <select class='form-control input-sm' id='page-size'"
        << (allowResize ? "" : " disabled") << ">";
    constexpr ui32 sizes[] = {10, 25, 50, MaxPageRows};
    for (ui32 size : sizes) {
        out << "<option" << (size == limit ? " selected" : "") << ">" << size << "</option>";
    }
    if (std::ranges::find(sizes, limit) == std::end(sizes)) {
        out << "<option selected>" << limit << "</option>";
    }
    out << "</select><p class='help-block'>Find one row requires an exact key match. "
           "Browse starts at the entered key or the next higher key. "
           "Use <code>\\N</code> for NULL. When browsing, blank trailing fields after the first mean NULL. Use <code>\\E</code> for an empty string suffix.</p></form>";
}

constexpr TStringBuf PageScript = R"js(
<script id="db-script">
(function bindPage() {
    for (const container of document.querySelectorAll('.container')) {
        container.classList.replace('container', 'container-fluid');
        container.style.paddingInline = '5%';
    }
    const form = document.getElementById('go-form');
    const size = document.getElementById('page-size');
    const nav = document.getElementById('db-nav');
    function post(params) {
        const csrfToken = document.cookie.match(/(?:^|;\s*)csrf_token=([^;]*)/)?.[1] || '';
        return fetch('db', {
            method: 'POST', headers: {'X-CSRF-Token': csrfToken}, body: params
        });
    }
    async function navigate(params) {
        const page = form.closest('[data-db-page-v2]');
        page.inert = true;
        let next;
        try {
            const response = await post(params);
            const doc = new DOMParser().parseFromString(await response.text(), 'text/html');
            next = doc.querySelector('[data-db-page-v2], [data-db-page]');
            if (!response.ok || !next) throw new Error();
            // During an upgrade the other tablet may accept different form fields.
            if (next.querySelector('#go-form') &&
                doc.getElementById('db-script')?.textContent !== document.getElementById('db-script').textContent) {
                throw new Error();
            }
        } catch {
            next = document.createElement('div');
            const restart = document.createElement('a');
            restart.href = 'db?' + form.dataset.query;
            restart.textContent = 'Restart browsing';
            next.append('Could not load a compatible table page. ', restart);
        }
        const exhausted = next.querySelector('#db-exhausted');
        if (exhausted) {
            nav.querySelector('#db-exhausted')?.remove();
            nav.prepend(exhausted);
            page.inert = false;
            return;
        }
        const table = page.querySelector('table.table-sortable');
        const settings = table.config?.originalSettings;
        if (settings) {
            const sorter = window.jQuery(table);
            // The filter widget finishes asynchronously and still needs the old table config.
            if (table.config.widgetOptions.filter_initialized) sorter.trigger('destroy');
            else sorter.one('filterInit', () => queueMicrotask(() => {
                if (!table.isConnected) sorter.trigger('destroy');
            }));
        }
        page.replaceWith(next);
        if (next.querySelector('#go-form')) bindPage();
        next.scrollIntoView();
        if (settings) window.jQuery(next).find('table.table-sortable').tablesorter(settings);
    }
    form.onsubmit = event => {
        event.preventDefault();
        const params = new URLSearchParams(form.dataset.query);
        const parts = new FormData(form).getAll('EscapedKeyPart');
        if (event.submitter?.value === 'browse') {
            while (parts.length > 1 && !parts[parts.length - 1]) parts.pop();
        } else {
            params.set('Lookup', 'Exact');
        }
        for (const value of parts) params.append('EscapedKeyPart', value);
        params.set('MaxRows', size.value);
        navigate(params);
    };
    if (!size.disabled && window.jQuery) {
        // Only the original first row has a resize cursor.
        const table = window.jQuery(form).closest('[data-db-page-v2]').find('table.table-sortable');
        const first = table.find('tbody tr')[0];
        table.on('tablesorter-initialized sortEnd filterEnd', () => {
            size.disabled = table.find('tbody tr:visible')[0] !== first;
            size.title = size.disabled ? 'Restore the first row by clearing the filter or sort to resize.' : '';
        });
    }
    size.onchange = () => {
        // Keep edits locally and apply the new size on the next form submission.
        if ([...form.querySelectorAll('input')].some(input => input.value !== input.defaultValue)) return;
        const params = new URLSearchParams(nav.dataset.resize);
        params.set('MaxRows', size.value);
        navigate(params);
    };
    for (const button of nav.querySelectorAll('button[data-query]')) {
        button.onclick = () => navigate(new URLSearchParams(button.dataset.query));
    }
})();
</script>)js";

TStringBuf ValidateEscapes(TStringBuf text) {
    // UnescapeC accepts unknown escapes and unpaired surrogates.
    for (auto slash = text.find('\\'); slash != TStringBuf::npos; slash = text.find('\\')) {
        text.Skip(slash);
        const auto len = UnescapeCCharLen(text.data(), text.end());
        if (len == 1 || (len == 2 && TStringBuf("xuU").Contains(text[1]))) {
            return "Incomplete escape in key.";
        }
        const auto escape = text.Head(len);
        text.Skip(len);
        if (len == 2 && !TStringBuf("abfnrtv01234567\\\"'?").Contains(escape[1])) {
            return "Unsupported escape in key.";
        }
        if (escape[1] == 'u' || escape[1] == 'U') {
            const auto code = IntFromString<ui32, 16>(escape.SubStr(2));
            if (len == 6 && IsW16SurrogateLead(code)) {
                if (!text.StartsWith("\\u") || UnescapeCCharLen(text.data(), text.end()) != 6 ||
                    !IsW16SurrogateTail(IntFromString<ui16, 16>(text.SubStr(2, 4)))) {
                    return "Invalid Unicode escape in key.";
                }
                text.Skip(6);
            } else if (code > 0x10FFFF || (code >= 0xD800 && code <= 0xDFFF)) {
                return "Invalid Unicode escape in key.";
            }
        }
    }
    return {};
}

TStringBuf ParseKey(const TTableInfo& table, const TCgiParameters& cgi, bool exact, TSerializedCellVec& key) {
    TVector<TString> values;
    // Existing KeyPart clients send literal strings, including backslashes.
    const bool escaped = cgi.Has("EscapedKeyPart");
    if (escaped || cgi.Has("KeyPart")) {
        const TStringBuf field = escaped ? "EscapedKeyPart" : "KeyPart";
        const auto count = cgi.NumOfValues(field);
        if (cgi.Has("Key") || (escaped && cgi.Has("KeyPart")) ||
            count > table.KeyColumns.size() || (exact && count != table.KeyColumns.size())) {
            return "Invalid key components.";
        }
        for (const auto& value : cgi.Range(field)) {
            values.push_back(value);
        }
    } else {
        // Legacy Key ignores empty fields.
        StringSplitter(cgi.Get("Key")).Split(',').SkipEmpty().Take(table.KeyColumns.size()).Collect(&values);
    }

    TVector<TCell> cells(table.KeyColumns.size());
    // Literal KeyPart preserves empty strings even in a blank browse suffix.
    size_t required = values.size();
    while (!exact && required > 1 && values[required - 1].empty()) {
        --required;
    }
    size_t bytes = 0;
    for (size_t i = 0; i < values.size(); ++i) {
        auto& value = values[i];
        if (escaped && (i >= required || value == "\\N")) {
            continue;
        }
        auto number = [&](auto v) {
            if (TryFromString(value, v)) {
                cells[i] = TCell::Make(v);
            }
        };
        const auto type = table.Columns.at(table.KeyColumns[i]).PType.GetTypeId();
        switch (type) {
        case N::Int8: number(i8{}); break;
        case N::Byte: number(ui8{}); break;
        case N::Int16: number(i16{}); break;
        case N::Uint16: number(ui16{}); break;
        case N::Int32: number(i32{}); break;
        case N::Uint32: number(ui32{}); break;
        case N::Int64: number(i64{}); break;
        case N::Uint64: number(ui64{}); break;
        case N::String:
        case N::Utf8:
            if (escaped && i && value == "\\E") {
                value.clear();
            } else if (escaped) {
                if (auto error = ValidateEscapes(value)) {
                    return error;
                }
                value = UnescapeC(value);
            }
            if (type == N::Utf8 && !IsUtf<StrictUTF8::Yes>(value)) return "Invalid or unsupported key value.";
            cells[i] = TCell(value.data(), value.size());
            break;
        default:
            break;
        }
        if (cells[i].IsNull() && i < required) {
            return "Invalid or unsupported key value.";
        }
        bytes += cells[i].Size();
        if (bytes > MaxManualKeyBytes) {
            return "Key too large.";
        }
    }
    key = TSerializedCellVec(cells);
    return {};
}

bool IsEscapedString(NScheme::TTypeId type) {
    return type == N::String || type == N::String4k || type == N::String2m || type == N::Yson;
}

IOutputStream& RenderValue(IOutputStream& out, const TCell& cell, const NTable::TColumn& column, ui32 stringLimit) {
    if (cell.IsNull()) {
        return out << "<i>&lt;null&gt;</i>";
    }

    const auto type = column.PType.GetTypeId();
    if (IsEscapedString(type)) {
        return out << EncodeHtmlPcdata(EscapeC(cell.AsBuf().Head(stringLimit)));
    }
    switch (type) {
    case N::Bool: return out << cell.AsValue<bool>();
    case N::Date: return out << cell.AsValue<ui16>();
    case N::Datetime: return out << cell.AsValue<ui32>();
    case N::Timestamp: return out << cell.AsValue<ui64>();
    case N::Date32: return out << cell.AsValue<i32>();
    case N::Interval:
    case N::Datetime64:
    case N::Timestamp64:
    case N::Interval64: return out << cell.AsValue<i64>();
    case N::PairUi64Ui64: {
        const auto [first, second] = cell.AsValue<std::pair<ui64, ui64>>();
        return out << "(" << first << "," << second << ")";
    }
    case N::Utf8:
        if (column.KeyOrder != Max<ui32>()) {
            return RenderText(out, cell.AsBuf(), true);
        }
        [[fallthrough]];
    case N::Json:
        return out << EncodeHtmlPcdata(cell.AsBuf());
    case N::JsonDocument: return out << "(JsonDocument) " << EncodeHtmlPcdata(NBinaryJson::SerializeToJson(cell.AsBuf()));
    case N::DyNumber: return out << "(DyNumber) " << NDyNumber::DyNumberToString(cell.AsBuf());
    default:
        TString text;
        DbgPrintValue(text, cell, column.PType);
        return out << EncodeHtmlPcdata(text);
    }
}

}

class TExecutor::TTxExecutorDbMon : public TTransactionBase<TExecutor> {
public:
    NMon::TEvRemoteHttpInfo::TPtr Event;

    TTxExecutorDbMon(NMon::TEvRemoteHttpInfo::TPtr& event, TSelf *executor, TInstant deadline)
        : TBase(executor)
        , Event(event)
        , Deadline(deadline)
    {}

private:
    TInstant Deadline;
    struct TScan {
        TIntrusiveConstPtr<NTable::TRowScheme> Scheme;
        TCgiParameters Params;
        TSerializedCellVec RequestKey;
        TString FirstKey;
        TString LastKey;
        ui64 TotalDataSteps = 0;
        size_t PageBytes = 0;
        std::optional<TSerializedCellVec> LastSeenKey;
        TVector<TString> RenderedRows;
    } Scan;
    // A page miss retries the same transaction with its pages still pinned.
    ui32 RemainingKeys = MaxKeysPerTurn;
    bool ContinueScan = false;

    bool IsTimedOut() const {
        return TAppData::TimeProvider->Now() >= Deadline;
    }

    static TVector<TRawTypeValue> MakeRawKey(const NTable::TScheme::TTableInfo& tableInfo, TConstArrayRef<TCell> cells) {
        TVector<TRawTypeValue> key;
        key.reserve(cells.size());

        auto itColumn = tableInfo.KeyColumns.begin();
        for (const auto& cell : cells) {
            Y_ENSURE(itColumn != tableInfo.KeyColumns.end());
            const NTable::TColumn& columnInfo = tableInfo.Columns.find(*itColumn)->second;
            if (cell.IsNull()) {
                key.emplace_back();
            } else {
                key.emplace_back(cell.Data(), cell.Size(), columnInfo.PType.GetTypeId());
            }
            ++itColumn;
        }

        return key;
    }

public:
    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        if (IsTimedOut()) {
            return true;
        }

        auto reply = [&](const TString& html) {
            if (!IsTimedOut()) {
                ctx.Send(Event->Sender, new NMon::TEvRemoteHttpInfoRes(html));
            }
            return true;
        };
        if (!Scan.Scheme) {
            if (auto message = ReadParams(*Event->Get(), Scan.Params)) {
                return reply(TString(message));
            }
        }
        const auto& cgi = Scan.Params;
        ui32 tableId;
        if (!TryFromString(cgi.Get("TableID"), tableId)) {
            return reply("Invalid TableID");
        }
        const auto* table = txc.DB.GetScheme().GetTableInfo(tableId);
        if (!table) {
            return reply("Table not found");
        }

        TCgiParameters base{{"TabletID", ToString(Self->TabletId())}, {"TableID", ToString(tableId)}};
        if (cgi.Has("FollowerID")) {
            base.emplace("FollowerID", ToString(FromStringWithDefault<ui32>(cgi.Get("FollowerID"), 0)));
        }
        auto error = [&](TStringBuf message) {
            return reply(TStringBuilder() << "<div data-db-page>" << message << " <a href=\"db?" << base.QuotedPrint() << "\">Restart browsing</a></div>");
        };
        for (const auto& [name, value] : cgi) {
            if (name != "KeyPart" && name != "EscapedKeyPart" && cgi.NumOfValues(name) > 1) {
                return error("Duplicate parameter.");
            }
        }
        ui32 limit = MaxPageRows;
        if (cgi.Has("MaxRows") && (!TryFromString(cgi.Get("MaxRows"), limit) || !limit || limit > MaxPageRows)) {
            return error("MaxRows must be between 1 and 100.");
        }
        ui64 offset;
        if (cgi.Has("RowsOffset") && (!TryFromString(cgi.Get("RowsOffset"), offset) || offset != 0)) {
            return error("RowsOffset is no longer supported. Use Next or Prev.");
        }
        const bool reverse = cgi.Has("Before");
        const bool exact = cgi.Get("Lookup") == "Exact";
        const int boundaries = reverse + cgi.Has("After");
        const bool hasKey = cgi.Has("Key") || cgi.Has("KeyPart") || cgi.Has("EscapedKeyPart");
        if (exact && !hasKey) {
            return error("Invalid key components.");
        }
        const bool at = cgi.Has("At");
        const int cursors = boundaries + at;
        if (cursors > 1 || (cursors && hasKey)) {
            return error("Invalid page parameters.");
        }
        const TString prefix = KeyPrefix(*table);
        if (!Scan.Scheme) {
            Scan.Scheme = txc.DB.GetRowScheme(tableId);
            if (cursors && !DecodeKey(*table, prefix, cgi.Get(reverse ? "Before" : at ? "At" : "After"), Scan.RequestKey)) {
                return error("Invalid page key.");
            }
            if (hasKey) {
                if (auto message = ParseKey(*table, cgi, exact, Scan.RequestKey)) {
                    return error(message);
                }
            }
        } else if (Scan.Scheme != txc.DB.GetRowScheme(tableId)) {
            return error("Table schema changed.");
        }
        auto start = MakeRawKey(*table, Scan.LastSeenKey ? Scan.LastSeenKey->GetCells() : Scan.RequestKey.GetCells());
        const auto columns = Scan.Scheme->Tags();
        NTable::TKeyRange range;
        const bool exclusive = reverse || Scan.LastSeenKey || cgi.Has("After");
        if (reverse) {
            range.MaxKey = start;
            range.MaxInclusive = false;
        } else {
            range.MinKey = start;
            range.MinInclusive = !exclusive;
        }
        const bool preview = cgi.Has("MaxString");
        const ui32 stringLimit = std::clamp(FromStringWithDefault<ui32>(cgi.Get("MaxString"), MaxInlineBytes), 1u, MaxInlineBytes);
        auto read = [&](auto iter) -> std::optional<NTable::EReady> {
            iter->SkipBlobPayloads();
            while (true) {
                const auto ready = iter->NextDataWithSkipLimit(RemainingKeys);
                if (!ready || ready == NTable::EReady::Page) {
                    RemainingKeys -= iter->Stats.DeletedRowSkips;
                    // The iterator may have advanced past deleted keys since the last visible row.
                    if (const auto key = iter->GetKey().Cells(); !exact && key) {
                        Scan.LastSeenKey.emplace(key);
                    }
                }
                if (ready != NTable::EReady::Data) {
                    return ready;
                }
                --RemainingKeys;
                ++Scan.TotalDataSteps;
                if (!prefix.empty()) {
                    Scan.LastKey = EncodeKey(prefix, TSerializedCellVec::Serialize(iter->GetKey().Cells()));
                }
                if (Scan.RenderedRows.empty()) {
                    Scan.FirstKey = Scan.LastKey;
                }
                const auto tuple = iter->GetValues();
                TStringStream row;
                row << "<tr>";
                for (size_t i = 0; i < columns.size(); ++i) {
                    row << "<td>";
                    const auto& column = table->Columns.at(columns[i]);
                    if (column.IsSensitive) {
                        row << "<i>&lt;HIDDEN VALUE&gt;</i>";
                    } else if (iter->Row().GetCellOp(i) == NTable::ELargeObj::Inline &&
                               (tuple.Columns[i].Size() <= MaxInlineBytes || IsEscapedString(tuple.Types[i].GetTypeId()))) {
                        RenderValue(row, tuple.Columns[i], column, stringLimit);
                    } else {
                        row << "<i>Large value omitted</i>";
                    }
                    row << "</td>";
                }
                row << "</tr>";
                const auto& html = row.Str();
                // Finish this row so either direction can resume from its key.
                Scan.PageBytes += Max(html.size(), TSerializedCellVec::SerializedSize(tuple.Cells()));
                Scan.RenderedRows.push_back(html);
                if (exact || Scan.RenderedRows.size() == limit || Scan.PageBytes >= PageRowBytes) {
                    return ready;
                }
            }
        };
        const auto ready = reverse ? read(txc.DB.IterateRangeReverse(tableId, range, columns))
            : exact ? read(txc.DB.IterateExact(tableId, start, columns))
            : read(txc.DB.IterateRange(tableId, range, columns));
        if (IsTimedOut()) {
            return true;
        }
        if (!ready) {
            // Complete this read-only transaction to unpin pages before the next turn.
            ContinueScan = true;
            return true;
        }
        if (ready == NTable::EReady::Page) {
            // Storage adds one row for truncation checks. This viewer needs no lookahead.
            const auto remaining = limit - Scan.RenderedRows.size();
            if (!exact && remaining > 1 && !cgi.Has("DisableOffsetScanPrecharge")) {
                if (Scan.LastSeenKey) {
                    start = MakeRawKey(*table, Scan.LastSeenKey->GetCells());
                    (reverse ? range.MaxKey : range.MinKey) = start;
                }
                ui64 flags = NTable::EHint::FirstSliceOnly;
                if (exclusive || Scan.LastSeenKey) {
                    flags |= NTable::EHint::ExclusiveStart;
                }
                // One main page can span many large secondary pages. Fetch those on demand.
                txc.DB.Precharge(tableId, range.MinKey, range.MaxKey, {}, flags,
                    remaining - 1, PrechargeBytes,
                    reverse ? NTable::EDirection::Reverse : NTable::EDirection::Forward);
            }
            return false;
        }

        const auto cells = Scan.RequestKey.GetCells();
        TVector<TString> values(hasKey ? cells.size() : 0);
        for (size_t i = 0; i < values.size(); ++i) {
            const auto& cell = cells[i];
            const auto& type = table->Columns.at(table->KeyColumns[i]).PType;
            if (cell.IsNull()) {
                values[i] = "\\N";
            } else if (i && !cell.Size()) {
                values[i] = "\\E";
            } else if (type.GetTypeId() == N::Utf8 && cell.AsBuf().find_first_of(TStringBuf("\\\r\n\0", 4)) == TStringBuf::npos) {
                values[i] = cell.AsBuf();
            } else {
                // Canonical numbers keep resize requests within the key input budget.
                DbgPrintValue(values[i], cell, type);
            }
        }
        TStringStream out;
        out << "<div data-db-page-v2><h3>" << table->Id << ":" << EncodeHtmlPcdata(table->Name) << "</h3>";
        auto params = base;
        params.emplace("MaxRows", ToString(limit));
        if (preview) {
            params.emplace("MaxString", ToString(stringLimit));
        }
        if (reverse) {
            Scan.FirstKey.swap(Scan.LastKey);
            Reverse(Scan.RenderedRows.begin(), Scan.RenderedRows.end());
        }
        const bool seek = !exact && !values.empty() && !prefix.empty();
        auto resize = params;
        if (seek) {
            for (const auto& value : values) {
                resize.emplace("EscapedKeyPart", value);
            }
        } else if (!exact && Scan.FirstKey) {
            resize.emplace("At", Scan.FirstKey);
        }
        out << "<nav id='db-nav' aria-label='Table pages' style='position:sticky;top:0;z-index:2;background:white;padding:6px 0'"
            << " data-resize=\"" << resize.QuotedPrint() << "\">";
        auto button = [&](TStringBuf label, TStringBuf icon, const TCgiParameters& query) {
            out << " <button type='button' class='btn btn-default btn-sm' data-query=\"" << query.QuotedPrint() << "\">"
                << "<span class='glyphicon glyphicon-" << icon << "' aria-hidden='true'></span> " << label << "</button>";
        };
        if (Scan.RenderedRows.empty()) {
            if (reverse || cgi.Has("After")) {
                out << "<span id='db-exhausted' role='status'>" << (reverse ? "No earlier rows." : "No more rows.") << "</span>";
            } else {
                out << (exact ? "No matching row." : "No more rows.");
            }
            if (seek) {
                Scan.FirstKey = EncodeKey(prefix, Scan.RequestKey.GetBuffer());
            }
        }
        if (cursors || hasKey || !Scan.RenderedRows.empty()) {
            button("First", "step-backward", params);
        }
        // Only check for more rows when the operator asks for them.
        if (!exact && (!Scan.RenderedRows.empty() || seek)) {
            if (!Scan.FirstKey || (!Scan.LastKey && !Scan.RenderedRows.empty())) {
                out << " Navigation unavailable for this key.";
            } else {
                auto prev = params;
                prev.emplace("Before", Scan.FirstKey);
                button("Prev", "chevron-left", prev);
                if (Scan.LastKey) {
                    params.emplace("After", Scan.LastKey);
                    button("Next", "chevron-right", params);
                }
            }
        }
        out << "</nav>";

        const bool allowResize = !exact && ((!cursors && values.empty()) || (Scan.FirstKey && Scan.LastKey));
        RenderControls(out, *table, base, values, limit, allowResize);

        out << "<div style='overflow-x:auto'><table class='table table-sortable'><thead><tr>";
        for (auto id : columns) {
            const auto& column = table->Columns.at(id);
            out << "<th>" << id << ":" << NScheme::TypeName(column.PType, column.PTypeMod)
                << " " << EncodeHtmlPcdata(column.Name) << "</th>";
        }
        out << "</tr></thead><tbody>";
        for (const auto& row : Scan.RenderedRows) {
            out << row;
        }
        out << "</tbody></table></div></div>" << PageScript;

        if (cgi.Has("TraceOffsetScan")) {
            out << "<!-- DbMonOffsetScanDataSteps=" << Scan.TotalDataSteps << " -->";
        }
        return reply(out.Str());
    }

    void Terminate(ETerminationReason reason, const TActorContext& ctx) override {
        if (reason != ETerminationReason::MemoryLimitExceeded) {
            return TBase::Terminate(reason, ctx);
        }
        if (!IsTimedOut()) {
            ctx.Send(Event->Sender, new NMon::TEvRemoteHttpInfoRes("<div data-db-page>Tablet read exceeded the transaction memory limit.</div>"));
        }
    }

    void Complete(const TActorContext&) override {
        if (ContinueScan && !IsTimedOut()) {
            auto next = MakeHolder<TTxExecutorDbMon>(Event, Self, Deadline);
            next->Scan = std::move(Scan);
            Self->Enqueue(next.Release());
        }
    }
};

void TExecutor::RenderHtmlDb(NMon::TEvRemoteHttpInfo::TPtr &ev, const TActorContext &ctx) const {
    const_cast<TExecutor*>(this)->Execute(new TTxExecutorDbMon(ev, const_cast<TExecutor*>(this), GetDbMonRequestDeadline(ev)), ctx);
}


}
}
