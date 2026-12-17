#include "flat_executor.h"
#include "flat_exec_memory.h"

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
constexpr ui32 ValueChunkBytes = 64 * 1024;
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
    // Allow four escape characters per key byte plus form names, NULL markers and controls.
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
        if (param.GetKey() == "Key" || (param.GetKey() == "KeyPart" && param.GetValue() != "\\N")) {
            keyBytes += param.GetValue().size();
        }
    }
    if (keyBytes > 4 * MaxManualKeyBytes) {
        return "Key too large.";
    }
    static constexpr TStringBuf fields[] = {
        "TableID", "FollowerID", "MaxRows", "RowsOffset", "MaxString", "Key", "KeyPart", "Lookup",
        "At", "After", "Before", "Column", "ValueOffset", "TraceOffsetScan", "DisableOffsetScanPrecharge",
    };
    for (const auto& param : post) {
        if (std::ranges::find(fields, TStringBuf(param.GetKey())) != std::end(fields)) {
            cgi.emplace(param.GetKey(), param.GetValue());
        }
    }
    return {};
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

void RenderControls(IOutputStream& out, const TTableInfo& table, const TCgiParameters& base, TConstArrayRef<TString> values, ui32 limit, bool allowResize) {
    out << "<div class='alert alert-info'><b>Live data.</b> Rows may change between pages. "
           "Each click on Show value or Show more rereads the cell. Chunks may come from different versions.</div>"
        << "<form id='go-form' method='post' class='form-inline' data-query='" << base.QuotedPrint() << "'>";
    for (size_t i = 0; i < table.KeyColumns.size(); ++i) {
        const auto id = table.KeyColumns[i];
        const auto& column = table.Columns.at(id);
        const auto type = column.PType.GetTypeId();
        const bool string = type == N::String || type == N::Utf8;
        out << "<label for='key" << id << "'>" << EncodeHtmlPcdata(column.Name) << "</label> "
            << "<input class='form-control input-sm' type='" << (column.IsSensitive ? "password" : "text")
            << "' name='KeyPart'"
            << (string ? " placeholder='Text with C escapes'" : "")
            << " id='key" << id << "' value='";
        if (!column.IsSensitive && i < values.size()) {
            if (i && string && values[i].empty()) {
                out << "\\E";
            } else {
                RenderText(out, values[i]);
            }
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
           "Use <code>\\N</code> for NULL. Blank trailing fields after the first mean NULL. Use <code>\\E</code> for an empty string suffix.</p></form>";
}

constexpr TStringBuf PageScript = R"js(
<script>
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
        const page = form.closest('[data-db-page]');
        page.inert = true;
        let next;
        try {
            // A query-only tablet cannot interpret the POST. Never display its first row as a match.
            const response = await post(params);
            const doc = new DOMParser().parseFromString(await response.text(), 'text/html');
            next = doc.querySelector('[data-db-page]');
            if (!response.ok || !next) throw new Error();
        } catch {
            next = document.createElement('div');
            const restart = document.createElement('a');
            restart.href = 'db?' + form.dataset.query;
            restart.textContent = 'Restart browsing';
            next.append('Could not load a compatible table page. ', restart);
        }
        const table = page.querySelector('table.table-sortable');
        const settings = table.config?.originalSettings;
        if (settings) {
            const sorter = window.jQuery(table);
            // The filter widget finishes asynchronously and still needs the old table config.
            if (table.config.widgetOptions.filter_initialized) sorter.trigger('destroy');
            else sorter.one('filterInit', () => queueMicrotask(() => {
                if (!table.isConnected) sorter.trigger('destroy'); // Back may have restored this page.
            }));
        }
        page.replaceWith(next);
        if (next.querySelector('#go-form')) bindPage();
        next.scrollIntoView();
        const back = next.querySelector('#db-back');
        if (back) {
            back.classList.remove('hidden');
            back.onclick = () => {
                page.inert = false;
                next.replaceWith(page);
                if (settings) window.jQuery(table).tablesorter(settings);
                page.scrollIntoView();
            };
        } else if (settings) {
            window.jQuery(next).find('table.table-sortable').tablesorter(settings);
        }
    }
    form.onsubmit = event => {
        event.preventDefault();
        const params = new URLSearchParams(form.dataset.query);
        const parts = new FormData(form).getAll('KeyPart');
        for (let i = parts.length - 1; i > 0 && !parts[i]; --i) parts[i] = '\\N';
        parts.forEach((value, i) => params.append('KeyPart', i && value === '\\E' ? '' : value));
        if (event.submitter?.value !== 'browse') params.set('Lookup', 'Exact');
        params.set('MaxRows', size.value);
        navigate(params);
    };
    size.onchange = () => {
        const params = new URLSearchParams(nav.dataset.resize);
        params.set('MaxRows', size.value);
        navigate(params);
    };
    for (const button of nav.querySelectorAll('button[data-query]')) {
        button.onclick = () => navigate(new URLSearchParams(button.dataset.query));
    }
    for (const button of document.querySelectorAll('button[data-column]')) {
        button.onclick = async () => {
            button.disabled = true;
            const cell = button.parentElement;
            const params = new URLSearchParams(form.dataset.query);
            params.set('At', button.closest('tr').dataset.key);
            params.set('Column', button.dataset.column);
            if (button.dataset.offset) params.set('ValueOffset', button.dataset.offset);
            try {
                const response = await post(params);
                const doc = new DOMParser().parseFromString(await response.text(), 'text/html');
                const status = doc.getElementById('db-value-status');
                const value = doc.getElementById('db-value');
                if (!response.ok || (!value && !status)) throw new Error();
                if (!button.dataset.offset) cell.replaceChildren(button);
                if (status) {
                    status.removeAttribute('id');
                    status.className = 'text-warning';
                    status.setAttribute('role', 'status');
                    button.before(' ', status, ' ');
                    delete button.dataset.offset;
                    button.textContent = 'Reload value';
                    return;
                }
                cell.style.whiteSpace = 'pre-wrap';
                const text = value.hasAttribute('data-utf8')
                    ? new TextDecoder('utf-8', {ignoreBOM: true}).decode(Uint8Array.from(atob(value.textContent), c => c.charCodeAt(0)))
                    : value.textContent;
                button.before(text);
                if (value.dataset.next) {
                    button.dataset.offset = value.dataset.next;
                    button.textContent = 'Show more';
                } else {
                    button.remove();
                    const table = cell.closest('table');
                    const config = table.config;
                    if (config) {
                        // This tablesorter updates parsed text only. Filters also use the raw cell.
                        const row = config.cache[0].normalized[cell.parentElement.sectionRowIndex];
                        row[config.columns].raw[cell.cellIndex] = window.jQuery.tablesorter.getElementText(config, cell, cell.cellIndex);
                        window.jQuery(table).trigger('updateCell', [cell, false]);
                    }
                }
            } catch {
                button.textContent = 'Could not load value. Retry';
            } finally {
                button.disabled = false;
            }
        };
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

TStringBuf ParseKey(const TTableInfo& table, const TCgiParameters& cgi, bool exact, TVector<TString>& values, TSerializedCellVec& key) {
    const bool escaped = cgi.Has("KeyPart");
    if (escaped) {
        const auto count = cgi.NumOfValues("KeyPart");
        if (cgi.Has("Key") || count > table.KeyColumns.size() || (exact && count != table.KeyColumns.size())) {
            return "Invalid key components.";
        }
        for (const auto& value : cgi.Range("KeyPart")) {
            values.push_back(value);
        }
    } else {
        // Legacy Key ignores empty fields. Only KeyPart represents positional empty strings.
        StringSplitter(cgi.Get("Key")).Split(',').SkipEmpty().Take(table.KeyColumns.size()).Collect(&values);
    }

    TVector<TCell> cells(table.KeyColumns.size());
    // A blank browse suffix permits NULL for non-strings. Still parse empty strings in it.
    size_t required = values.size();
    while (!exact && required > 1 && values[required - 1].empty()) {
        --required;
    }
    size_t bytes = 0;
    for (size_t i = 0; i < values.size(); ++i) {
        auto& value = values[i];
        if (escaped && value == "\\N") {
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
            if (escaped) {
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

IOutputStream& RenderValue(IOutputStream& out, TDbTupleRef tuple, size_t i, ui32 stringLimit) {
    const auto& cell = tuple.Columns[i];
    if (cell.IsNull()) {
        return out << "<i>&lt;null&gt;</i>";
    }

    const auto type = tuple.Types[i].GetTypeId();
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
    case N::Json:
        return RenderText(out, cell.AsBuf(), type == N::Utf8);
    case N::JsonDocument: return out << "(JsonDocument) " << EncodeHtmlPcdata(NBinaryJson::SerializeToJson(cell.AsBuf()));
    case N::DyNumber: return out << "(DyNumber) " << NDyNumber::DyNumberToString(cell.AsBuf());
    default:
        TString text;
        DbgPrintValue(text, cell, tuple.Types[i]);
        return out << EncodeHtmlPcdata(text);
    }
}

constexpr auto InvalidOffset = "<span id='db-value-status'>Invalid value offset.</span>";

TString RenderChunk(TDbTupleRef tuple, ui32 offset, bool isKey) {
    const auto& cell = tuple.Columns[0];
    const auto type = tuple.Types[0].GetTypeId();
    const bool text = !cell.IsNull() && (type == N::Utf8 || type == N::Json);
    if (offset && (offset >= cell.Size() || (text && IsUTF8ContinuationByte(cell.AsBuf()[offset])))) {
        return InvalidOffset;
    }

    // Slice before formatting. Escaping a large cell can multiply its size.
    auto chunk = cell.AsBuf().SubStr(offset).Head(ValueChunkBytes);
    while (text && !chunk.empty() && offset + chunk.size() < cell.Size() && IsUTF8ContinuationByte(cell.AsBuf()[offset + chunk.size()])) {
        chunk.Chop(1);
    }
    if (chunk.empty() && cell.Size()) {
        return InvalidOffset;
    }
    const auto next = offset + chunk.size();
    const bool more = next < cell.Size();
    TStringStream value;
    value << "<span id='db-value'";
    if (more) {
        value << " data-next='" << next << "'";
    }
    if (text && isKey) {
        // Keep expanded keys copyable into the same C-escaped input as inline keys.
        RenderText(value << ">", chunk, true);
    } else if (text) {
        // HTML parsing would normalize CR and drop embedded NULs.
        value << " data-utf8>" << Base64Encode(chunk);
    } else if (!offset && cell.Size() <= MaxInlineBytes) {
        RenderValue(value << ">", tuple, 0, MaxInlineBytes);
    } else {
        value << ">";
        if (!offset && !IsEscapedString(type)) {
            value << "Stored bytes: ";
        }
        // Give EscapeC its usual one-byte lookahead, then omit that byte from this chunk.
        auto escaped = EscapeC(chunk.data(), chunk.size() + more);
        if (more) {
            escaped.resize(escaped.size() - EscapeC(cell.AsBuf()[next]).size());
        }
        value << EncodeHtmlPcdata(escaped);
    }
    value << "</span>";
    return value.Str();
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
        TVector<TString> KeyValues;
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
            if (name != "KeyPart" && cgi.NumOfValues(name) > 1) {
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
        const bool expand = cgi.Has("Column");
        const bool exact = cgi.Get("Lookup") == "Exact";
        const int boundaries = reverse + cgi.Has("After") + cgi.Has("At");
        const bool hasKey = cgi.Has("Key") || cgi.Has("KeyPart");
        if (exact && !hasKey) {
            return error("Invalid key components.");
        }
        if (boundaries > 1 || (boundaries && hasKey) || (expand && (!cgi.Has("At") || cgi.Has("Lookup")))) {
            return error("Invalid page parameters.");
        }
        const TString prefix = KeyPrefix(*table);
        if (!Scan.Scheme) {
            Scan.Scheme = txc.DB.GetRowScheme(tableId);
            if (boundaries && !DecodeKey(*table, prefix, cgi.Get(reverse ? "Before" : cgi.Has("At") ? "At" : "After"), Scan.RequestKey)) {
                return error("Invalid page key.");
            }
            if (hasKey) {
                if (auto message = ParseKey(*table, cgi, exact, Scan.KeyValues, Scan.RequestKey)) {
                    return error(message);
                }
            }
        } else if (Scan.Scheme != txc.DB.GetRowScheme(tableId)) {
            return error("Table schema changed.");
        }
        auto start = MakeRawKey(*table, Scan.LastSeenKey ? Scan.LastSeenKey->GetCells() : Scan.RequestKey.GetCells());
        if (expand) {
            ui32 offset = 0;
            if (cgi.Has("ValueOffset") && !TryFromString(cgi.Get("ValueOffset"), offset)) {
                return reply(InvalidOffset);
            }
            ui32 column;
            if (!TryFromString(cgi.Get("Column"), column) || !table->Columns.contains(column) ||
                table->Columns.at(column).IsSensitive) {
                return error("Value unavailable.");
            }
            auto iter = txc.DB.IterateExact(tableId, start, {column});
            const auto ready = iter->Next(NTable::ENext::Data);
            if (ready == NTable::EReady::Page) {
                return false;
            }
            if (ready != NTable::EReady::Data) {
                return reply("<span id='db-value-status'>Row no longer exists.</span>");
            }
            return reply(RenderChunk(iter->GetValues(), offset, table->Columns.at(column).KeyOrder != Max<ui32>()));
        }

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
                bool deferred = false;
                for (size_t i = 0; i < columns.size(); ++i) {
                    row << "<td>";
                    if (table->Columns.at(columns[i]).IsSensitive) {
                        row << "<i>&lt;HIDDEN VALUE&gt;</i>";
                    } else if (iter->Row().GetCellOp(i) == NTable::ELargeObj::Inline &&
                               (tuple.Columns[i].Size() <= MaxInlineBytes || (preview && IsEscapedString(tuple.Types[i].GetTypeId())))) {
                        RenderValue(row, tuple, i, stringLimit);
                    } else if (Scan.LastKey.empty()) {
                        row << "<i>Cannot expand this key</i>";
                    } else {
                        deferred = true;
                        row << "<button data-column='" << columns[i] << "'>Show value</button>";
                    }
                    row << "</td>";
                }
                row << "</tr>";
                auto& html = row.Str();
                if (deferred) {
                    html.insert(TStringBuf("<tr").size(), TStringBuilder() << " data-key='" << Scan.LastKey << "'");
                }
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
            // Speculative pages count against the same hard limit as required reads.
            if (!exact && remaining > 1 && !Self->Memory->Profile->GetTxMemoryLimit() && !cgi.Has("DisableOffsetScanPrecharge")) {
                if (Scan.LastSeenKey) {
                    start = MakeRawKey(*table, Scan.LastSeenKey->GetCells());
                    (reverse ? range.MaxKey : range.MinKey) = start;
                }
                ui64 flags = NTable::EHint::FirstSliceOnly;
                if (exclusive || Scan.LastSeenKey) {
                    flags |= NTable::EHint::ExclusiveStart;
                }
                // Only the iterator knows which secondary groups survive newer writes.
                txc.DB.Precharge(tableId, range.MinKey, range.MaxKey, {}, flags,
                    remaining - 1, PrechargeBytes,
                    reverse ? NTable::EDirection::Reverse : NTable::EDirection::Forward);
            }
            return false;
        }

        TStringStream out;
        auto& values = Scan.KeyValues;
        values.resize(hasKey ? Scan.RequestKey.GetCells().size() : 0);
        for (size_t i = 0; i < values.size(); ++i) {
            if (Scan.RequestKey.GetCells()[i].IsNull()) {
                values[i] = "\\N";
                continue;
            }
            const auto type = table->Columns.at(table->KeyColumns[i]).PType.GetTypeId();
            if (type == N::String || (type == N::Utf8 && values[i].find_first_of(TStringBuf("\\\r\n\0", 4)) != TString::npos)) {
                values[i] = EscapeC(values[i]);
            }
        }
        out << "<div data-db-page><h3>" << table->Id << ":" << EncodeHtmlPcdata(table->Name) << "</h3>";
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
                resize.emplace("KeyPart", value);
            }
        } else if (boundaries && Scan.FirstKey) {
            resize.emplace("At", Scan.FirstKey);
        }
        out << "<nav id='db-nav' aria-label='Table pages' style='position:sticky;top:0;z-index:2;background:white;padding:6px 0'"
            << " data-resize=\"" << resize.QuotedPrint() << "\">";
        auto button = [&](TStringBuf label, TStringBuf icon, const TCgiParameters& query) {
            out << " <button type='button' class='btn btn-default btn-sm' data-query=\"" << query.QuotedPrint() << "\">"
                << "<span class='glyphicon glyphicon-" << icon << "' aria-hidden='true'></span> " << label << "</button>";
        };
        if (Scan.RenderedRows.empty()) {
            out << (exact ? "No matching row." : reverse ? "No earlier rows." : "No more rows.");
            if (reverse || cgi.Has("After")) {
                out << " <button id='db-back' type='button' class='btn btn-default btn-sm hidden'>"
                       "<span class='glyphicon glyphicon-arrow-left' aria-hidden='true'></span> Back</button>";
            }
            if (seek) {
                Scan.FirstKey = EncodeKey(prefix, Scan.RequestKey.GetBuffer());
            }
        }
        if (boundaries || hasKey || !Scan.RenderedRows.empty()) {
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

        const bool allowResize = !exact && ((!boundaries && values.empty()) || (Scan.FirstKey && Scan.LastKey));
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
