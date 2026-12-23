#include "data_packer.h"
#include "format_handler.h"

#include <ydb/core/fq/libs/row_dispatcher/format_handler/filters/consumer.h>
#include <ydb/core/fq/libs/row_dispatcher/format_handler/filters/purecalc_filter.h>
#include <ydb/core/fq/libs/row_dispatcher/format_handler/parsers/parser_base.h>
#include <ydb/core/fq/libs/row_dispatcher/format_handler/parsers/raw_parser.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/yql/dq/common/rope_over_buffer.h>

#include <util/generic/queue.h>
#include <yql/essentials/public/purecalc/interface/exception.h>

#define YDB_LOG_THIS_FILE_COMPONENT ::NKikimrServices::FQ_ROW_DISPATCHER

namespace NFq::NRowDispatcher {

namespace {

class TTopicFormatHandler: public NActors::TActor<TTopicFormatHandler>, public ITopicFormatHandler, public TTypeParser {
    using TBase = NActors::TActor<TTopicFormatHandler>;

public:
    [[maybe_unused]] static constexpr char ActorName[] = "FQ_ROW_DISPATCHER_FORMAT_HANDLER";

private:
    struct TCounters {
        TCountersDesc Desc;

        NMonitoring::TDynamicCounters::TCounterPtr ActiveFormatHandlers;
        NMonitoring::TDynamicCounters::TCounterPtr ActiveClients;

        TCounters(const TCountersDesc& counters, const TSettings& settings)
            : Desc(counters)
        {
            Desc.CountersSubgroup = Desc.CountersSubgroup->GetSubgroup("format", settings.ParsingFormat);

            Register();
        }

    private:
        void Register() {
            ActiveFormatHandlers = Desc.ReadGroupSubgroup->GetCounter("ActiveFormatHandlers", false);

            ActiveClients = Desc.CountersSubgroup->GetCounter("ActiveClients", false);
        }
    };

    using TColumnKey = std::pair<TString, TString>;   // Original JSON field name and exact type YSON

    struct TColumnDesc {
        ui64 ColumnId;   // Stable column id, used in TClientHandler
        TString TypeYson;
        std::unordered_set<NActors::TActorId> Clients;   // Set of clients with this column
    };

    class TParserHandler: public IParsedDataConsumer {
    public:
        using TPtr = TIntrusivePtr<TParserHandler>;

    public:
        TParserHandler(TTopicFormatHandler& self, TVector<TSchemaColumn> parerSchema)
            : Self(self)
            , ParerSchema(parerSchema)
            , LogPrefix(TStringBuilder() << Self.LogPrefix << "TParserHandler: ")
        {
        }

    public:
        const TVector<TSchemaColumn>& GetColumns() const override {
            return ParerSchema;
        }

        bool SupportsColumnErrors() const override {
            return true;
        }

        void OnParsingError(TStatus status) override {
            YDB_LOG_ERROR("Got parsing error",
                {"logPrefix", LogPrefix},
                {"error", status.GetErrorMessage()});
            Self.FatalError(status);
        }

        void OnParsedData(ui64 numberRows) override {
            if (Self.FatalErrorStatus) {
                return;
            }

            YDB_LOG_TRACE("Got parsed data",
                {"logPrefix", LogPrefix},
                {"numberRows", numberRows});

            Self.ParsedData.assign(ParerSchema.size(), std::span<NYql::NUdf::TUnboxedValue>());
            Self.ColumnFailures.clear();
            for (size_t i = 0; i < ParerSchema.size(); ++i) {
                auto columnStatus = Self.Parser->GetParsedColumnView(i);
                if (Y_LIKELY(columnStatus.IsSuccess())) {
                    const auto column = columnStatus.DetachResult();
                    Self.ParsedData[i] = column.Values;
                    if (!column.Failures.empty()) {
                        if (Self.ColumnFailures.empty()) {
                            Self.ColumnFailures.resize(ParerSchema.size());
                        }
                        Self.ColumnFailures[i] = column.Failures;
                    }
                } else {
                    OnColumnError(i, columnStatus);
                }
            }

            Self.Offsets = Self.Parser->GetOffsets();
            Self.ProcessData(numberRows);
        }

    private:
        void OnColumnError(ui64 columnIndex, TStatus status) {
            const auto& column = ParerSchema[columnIndex];
            YDB_LOG_WARN("Failed to parse column",
                {"logPrefix", LogPrefix},
                {"column", column},
                {"error", status.GetErrorMessage()});

            const auto columnIt = Self.ColumnsDesc.find({ column.Name, column.TypeYson });
            if (columnIt == Self.ColumnsDesc.end()) {
                return;
            }

            for (const auto clientId : columnIt->second.Clients) {
                const auto clientIt = Self.Clients.find(clientId);
                if (clientIt != Self.Clients.end()) {
                    clientIt->second->OnClientError(status);
                }
            }
        }

    private:
        TTopicFormatHandler& Self;
        const TVector<TSchemaColumn> ParerSchema;
        const TString LogPrefix;
    };

    class TClientHandler: public IProcessedDataConsumer {
    public:
        using TPtr = TIntrusivePtr<TClientHandler>;

    public:
        TClientHandler(TTopicFormatHandler& self, IClientDataConsumer::TPtr client)
            : Self(self)
            , Client(client)
            , Columns(Client->GetColumns())
            , LogPrefix(TStringBuilder() << Self.LogPrefix << "TClientHandler " << Client->GetClientId() << ": ")
            , FilteredRow(Columns.size())
            , DataPacker(Self.Config.MemoryQuotaManager, sizeof(ui64), Self.Counters.Desc.ReadGroupSubgroup)
            , ClientDataMemory(Self.Config.MemoryQuotaManager, "ClientDataMemory", Self.Counters.Desc.ReadGroupSubgroup)
        {
            ColumnsIds.reserve(Columns.size());
        }

        IClientDataConsumer::TPtr GetClient() const {
            return Client;
        }

        void Accept() {
            Accepted = true;
        }

        bool IsAccepted() const {
            return Accepted;
        }

        bool IsStarted() const override {
            return ClientStarted && !ClientFailed;
        }

        TStatus SetupColumns() {
            if (Columns.empty()) {
                return TStatus::Fail(EStatusId::INTERNAL_ERROR, "Client should have at least one column in schema");
            }

            for (const auto& column : Columns) {
                if (Self.Settings.ParsingFormat != "json_each_row") {
                    const auto existing = Self.ColumnsDesc.lower_bound({ column.Name, TString() });
                    if (existing != Self.ColumnsDesc.end() && existing->first.first == column.Name &&
                        existing->first.second != column.TypeYson) {
                        return TStatus::Fail(EStatusId::SCHEME_ERROR,
                            TStringBuilder() << "Use the same column type in all queries via RD, current type for column `" << column.Name
                                             << "` is " << existing->first.second << " (requested type is " << column.TypeYson << ")");
                    }
                }
                const auto it = Self.ColumnsDesc.find({ column.Name, column.TypeYson });
                if (it != Self.ColumnsDesc.end()) {
                    it->second.Clients.emplace(Client->GetClientId());
                    ColumnsIds.emplace_back(it->second.ColumnId);
                } else {
                    ui64 columnId = Self.MaxColumnId;
                    if (Self.FreeColumnIds) {
                        columnId = Self.FreeColumnIds.back();
                        Self.FreeColumnIds.pop_back();
                    }

                    Self.ColumnsDesc[{ column.Name, column.TypeYson }] =
                        TColumnDesc{ .ColumnId = columnId, .TypeYson = column.TypeYson, .Clients = { Client->GetClientId() } };
                    Self.MaxColumnId = std::max(Self.MaxColumnId, columnId + 1);
                    ColumnsIds.emplace_back(columnId);
                }
            }

            return SetupPacker();
        }

        bool HasData() const {
            return NumberRows || Watermark || !ClientData.empty();
        }

        TQueue<TDataBatch> ExtractClientData(ui64 maxBatchSize) {
            FinishPacking();

            TQueue<TDataBatch> result;

            if (ClientDataMemory.GetSize() <= maxBatchSize) {
                result.swap(ClientData);
                ClientDataMemory.Resize(0);
            } else {
                ui64 extractedSize = 0;
                while (!ClientData.empty() && (result.empty() || extractedSize + ClientData.front().TotalSize <= maxBatchSize)) {
                    extractedSize += ClientData.front().TotalSize;
                    result.emplace(std::move(ClientData.front()));
                    ClientData.pop();
                }

                ClientDataMemory.Resize(ClientDataMemory.GetSize() - extractedSize);
            }

            YDB_LOG_TRACE("ExtractClientData",
                {"logPrefix", LogPrefix},
                {"numberBatches", result.size()});
            return result;
        }

        void OnClientError(TStatus status) {
            if (ClientFailed) {
                return;
            }
            ClientFailed = true;
            YDB_LOG_WARN("OnClientError",
                {"logPrefix", LogPrefix},
                {"error", status.GetErrorMessage()});
            Client->OnClientError(std::move(status));
        }

    public:
        NActors::TActorId GetClientId() const override {
            return Client->GetClientId();
        }

        const TVector<TSchemaColumn>& GetColumns() const override {
            return Columns;
        }

        const TVector<ui64>& GetColumnIds() const override {
            return ColumnsIds;
        }

        std::optional<ui64> GetNextMessageOffset() const override {
            return Client->GetNextMessageOffset();
        }

        const TString& GetFilterExpr() const override {
            return Client->GetFilterExpr();
        }

        const TString& GetWatermarkExpr() const override {
            return Client->GetWatermarkExpr();
        }

        TPurecalcCompileSettings GetPurecalcSettings() const override {
            return Client->GetPurecalcSettings();
        }

        void OnError(TStatus status) override {
            OnClientError(std::move(status));
        }

        void OnStart() override {
            ClientStarted = true;
            Client->StartClientSession();
        }

    private:
        void OnWatermark(ui64 offset, TMaybe<ui64> maybeWatermark) {
            if (!maybeWatermark) {
                return;
            }
            const auto watermark = TInstant::MicroSeconds(*maybeWatermark);
            if (Watermark < watermark) {
                Watermark = watermark;
            }
            YDB_LOG_TRACE("OnWatermark",
                {"logPrefix", LogPrefix},
                {"offset", offset},
                {"watermark", watermark});
        }

    public:
        void OnData(const NYql::NUdf::TUnboxedValue* value) override {
            ui64 rowId;
            bool filter = true;
            TMaybe<ui64> maybeWatermark = Nothing();
            if (value->IsEmbedded()) {
                rowId = value->Get<ui64>();
            } else if (value->IsBoxed()) {
                if (value->GetListLength() == 2 || value->GetListLength() == 3) {
                    filter = value->GetElement(0).Get<bool>();
                    rowId = value->GetElement(1).Get<ui64>();
                    if (value->GetListLength() == 3 && value->GetElement(2)) {
                        maybeWatermark = value->GetElement(2).Get<ui64>();
                    }
                } else {
                    Y_ENSURE(false, "Unexpected output schema size (" << value->GetListLength() << " elements)");
                }
            } else {
                Y_ENSURE(false, "Expected embedded or list from purecalc");
            }

            Y_ENSURE(rowId < Self.Offsets.size());
            const auto offset = Self.Offsets[rowId];
            if (PendingMessage && Offset != offset) {
                FinishMessage();
            }
            Offset = offset;
            if (const auto nextOffset = Client->GetNextMessageOffset(); nextOffset && Offset < *nextOffset) {
                YDB_LOG_TRACE("OnData, skip due to next message offset",
                    {"logPrefix", LogPrefix},
                    {"historicalOffset", Offset},
                    {"nextOffset", *nextOffset});
                return;
            }

            PendingMessage = true;
            auto newNumberRows = NumberRows;
            auto newDataPackerSize = DataPackerSize;
            if (filter) {
                FilteredOffsets.push_back(Offset);

                Y_DEFER {
                    // Values allocated on parser allocator and should be released
                    FilteredRow.assign(Columns.size(), NYql::NUdf::TUnboxedValue());
                };

                for (size_t i = 0; const ui64 columnId : ColumnsIds) {
                    auto& parsedData = Self.ParsedData[Self.ParserSchemaIndex[columnId]];
                    Y_DEBUG_ABORT_UNLESS(parsedData.size() > rowId);

                    // All data was locked in parser, so copy is safe
                    FilteredRow[i++] = parsedData[rowId];
                }
                with_lock(Self.Alloc) {
                    DataPacker.AddWideItem(FilteredRow.data(), FilteredRow.size());
                }

                ++newNumberRows;
                newDataPackerSize = DataPacker.PackedSizeEstimate();
            }

            OnWatermark(Offset, maybeWatermark);

            MessageRows += newNumberRows - NumberRows;
            MessageSize += newDataPackerSize - DataPackerSize;
            NumberRows = newNumberRows;
            DataPackerSize = newDataPackerSize;
        }

        void OnBatchFinish() override {
            FinishMessage();
        }

    private:
        void FinishMessage() {
            if (!PendingMessage) {
                return;
            }
            PendingMessage = false;
            if (MessageRows || Watermark) {
                YDB_LOG_TRACE("OnBatchFinish",
                    {"logPrefix", LogPrefix},
                    {"offset", Offset},
                    {"numberRows", MessageRows},
                    {"rowSize", MessageSize},
                    {"watermark", Watermark});
                Client->AddDataToClient(Offset, MessageRows, MessageSize, Watermark);
            }
            MessageRows = 0;
            MessageSize = 0;
            if (DataPackerSize > MAX_BATCH_SIZE) {
                FinishPacking();
            }
        }

    private:
        TStatus SetupPacker() {
            TVector<NKikimr::NMiniKQL::TType* const> columnTypes;
            columnTypes.reserve(Columns.size());
            for (const auto& column : Columns) {
                auto status = Self.ParseTypeYson(column.TypeYson);
                if (status.IsFail()) {
                    return status;
                }
                columnTypes.emplace_back(status.DetachResult());
            }

            with_lock(Self.Alloc) {
                DataPacker.SetPackerType(Self.ProgramBuilder->NewMultiType(columnTypes));
            }
            return TStatus::Success();
        }

        void FinishPacking() {
            if (!DataPacker.IsEmpty() || !Watermark.Empty()) {
                const TGuard<NKikimr::NMiniKQL::TScopedAlloc> guard(Self.Alloc);
                YDB_LOG_TRACE("FinishPacking",
                    {"logPrefix", LogPrefix},
                    {"size", DataPackerSize},
                    {"rows", FilteredOffsets.size()});
                if (FilteredOffsets.empty()) {
                    FilteredOffsets.push_back(Offset);
                }

                auto [data, size] = DataPacker.Finish();
                ClientDataMemory.Add(size);
                ClientData.emplace(
                    NYql::MakeReadOnlyRope(std::move(data)), std::move(FilteredOffsets), Watermark, size, NumberRows, DataPackerSize);

                NumberRows = 0;
                DataPackerSize = 0;
                FilteredOffsets.clear();
                Watermark.Clear();
            }
        }

    private:
        TTopicFormatHandler& Self;
        const IClientDataConsumer::TPtr Client;
        const TVector<TSchemaColumn> Columns;
        const TString LogPrefix;

        TVector<ui64> ColumnsIds;
        bool Accepted = false;
        bool ClientStarted = false;
        bool ClientFailed = false;
        bool PendingMessage = false;

        // Filtered data
        ui64 Offset;
        ui64 NumberRows = 0;
        ui64 DataPackerSize = 0;
        ui64 MessageRows = 0;
        ui64 MessageSize = 0;
        TVector<NYql::NUdf::TUnboxedValue> FilteredRow;   // Temporary value holder for DataPacket
        TMemoryLimitedDataPacker DataPacker;
        TVector<ui64> FilteredOffsets;   // Offsets of current batch in DataPacker
        TMaybe<TInstant> Watermark;
        TQueue<TDataBatch> ClientData;
        TMemoryQuota ClientDataMemory;
    };

public:
    TTopicFormatHandler(const TFormatHandlerConfig& config, const TSettings& settings, const TCountersDesc& counters)
        : TBase(&TTopicFormatHandler::StateFunc)
        , TTypeParser(__LOCATION__, config.FunctionRegistry, counters.CopyWithNewMkqlCountersName("row_dispatcher"), config.MemoryQuotaManager,
              "FormatHandlerAlloc")
        , Config(config)
        , Settings(settings)
        , LogPrefix(TStringBuilder() << "TTopicFormatHandler [" << Settings.ParsingFormat << "]: ")
        , Counters(counters, settings)
    {
        Counters.ActiveFormatHandlers->Inc();
    }

    ~TTopicFormatHandler() {
        Counters.ActiveFormatHandlers->Dec();
        Counters.ActiveClients->Set(0);

        with_lock(Alloc) {
            Clients.clear();
        }
    }

    STRICT_STFUNC_EXC(StateFunc,
        hFunc(TEvRowDispatcher::TEvPurecalcCompileResponse, Handle);
        hFunc(NActors::TEvents::TEvWakeup, Handle);
        hFunc(NActors::TEvents::TEvPoison, Handle);,
        ExceptionFunc(NKikimr::TMemoryLimitExceededException, HandleMemoryLimitException)
        ExceptionFunc(NYql::NPureCalc::TMemoryException, HandlePurecalcMemoryException)
        ExceptionFunc(std::exception, HandleException)
    )

    void Handle(TEvRowDispatcher::TEvPurecalcCompileResponse::TPtr& ev) {
        if (FatalErrorStatus) {
            return;
        }

        ForceRefresh();   // Clear parser before client is started (otherwise the client may receive too many new messages).

        if (Filters && !FatalErrorStatus) {
            Filters->OnCompileResponse(ev);
        }
    }

    void Handle(NActors::TEvents::TEvWakeup::TPtr&) {
        RefreshScheduled = false;

        if (Parser && !FatalErrorStatus) {
            YDB_LOG_TRACE("Refresh parser",
                {"logPrefix", LogPrefix});
            Parser->Refresh();
            ScheduleRefresh();
        }
    }

    void Handle(NActors::TEvents::TEvPoison::TPtr&) {
        if (Filters) {
            for (const auto& [clientId, _] : Clients) {
                Filters->RemoveProgram(clientId);
            }
            Filters.Reset();
        }
        PassAway();
    }

    void HandleMemoryLimitException(const NKikimr::TMemoryLimitExceededException& error) {
        FatalError(TStatus::Fail(EStatusId::OVERLOADED, GetMemoryLimitExceededMessage(error)));
    }

    void HandlePurecalcMemoryException(const NYql::NPureCalc::TMemoryException& error) {
        FatalError(TStatus::Fail(EStatusId::OVERLOADED, GetMemoryLimitExceededMessage(error)));
    }

    void HandleException(const std::exception& error) {
        YDB_LOG_ERROR("Got unexpected exception",
            {"logPrefix", LogPrefix},
            {"exception", error.what()});
        FatalError(
            TStatus::Fail(EStatusId::INTERNAL_ERROR, TStringBuilder() << "Format handler error, got unexpected exception: " << error.what()));
    }

public:
    void ParseRecords(const std::vector<TMessageStreamRecord>& records) override {
        if (FatalErrorStatus) {
            return;
        }

        YDB_LOG_TRACE("Send messages to parser",
            {"logPrefix", LogPrefix},
            {"messages", records.size()});

        if (!records.empty()) {
            CurrentOffset = records.back().Id.Offset;
        }

        if (Parser) {
            Parser->ParseRecords(records);
            ScheduleRefresh();
        } else if (!Clients.empty()) {
            FatalError(TStatus::Fail(EStatusId::INTERNAL_ERROR, "Failed to parse messages, expected empty clients set without parser"));
        }
    }

    TQueue<TDataBatch> ExtractClientData(NActors::TActorId clientId, ui64 maxBatchSize) override {
        if (FatalErrorStatus) {
            return {};
        }

        const auto it = Clients.find(clientId);
        if (it == Clients.end()) {
            return {};
        }

        return it->second->ExtractClientData(maxBatchSize);
    }

    bool HasClientData(NActors::TActorId clientId) const override {
        const auto it = Clients.find(clientId);
        return !FatalErrorStatus && it != Clients.end() && it->second->HasData();
    }

    TStatus AddClient(IClientDataConsumer::TPtr client) override {
        if (FatalErrorStatus) {
            return *FatalErrorStatus;
        }

        YDB_LOG_DEBUG("Add client",
            {"logPrefix", LogPrefix},
            {"clientId", client->GetClientId()});

        if (const auto clientOffset = client->GetNextMessageOffset()) {
            if (Parser && CurrentOffset && *CurrentOffset > *clientOffset) {
                YDB_LOG_DEBUG("Parser was flushed due to new historical offset",
                    {"logPrefix", LogPrefix},
                    {"clientOffset", *clientOffset},
                    {"currentOffset", *CurrentOffset});
                Parser->Refresh(true);
                if (FatalErrorStatus) {
                    return *FatalErrorStatus;
                }
            }
        }

        auto clientHandler = MakeIntrusive<TClientHandler>(*this, client);
        if (!Clients.emplace(client->GetClientId(), clientHandler).second) {
            return TStatus::Fail(EStatusId::INTERNAL_ERROR,
                TStringBuilder() << "Failed to create new client, client with id " << client->GetClientId() << " already exists");
        }
        Counters.ActiveClients->Inc();

        if (auto status = clientHandler->SetupColumns(); status.IsFail()) {
            RemoveClient(client->GetClientId());
            return status.AddParentIssue("Failed to modify common parsing schema");
        }

        if (auto status = UpdateParser(); status.IsFail()) {
            RemoveClient(client->GetClientId());
            return status.AddParentIssue("Failed to update parser with new client");
        }

        CreateFilters();

        auto programHolder = CreateProgramHolder(clientHandler, Config.MemoryQuotaManager, Counters.Desc.ReadGroupSubgroup);
        if (auto status = Filters->AddPrograms(clientHandler, std::move(programHolder)); status.IsFail()) {
            RemoveClient(client->GetClientId());
            return status.AddParentIssue("Failed to create filter for new client");
        }

        clientHandler->Accept();
        return TStatus::Success();
    }

    void RemoveClient(NActors::TActorId clientId) override {
        YDB_LOG_DEBUG("Remove client",
            {"logPrefix", LogPrefix},
            {"clientId", clientId});

        if (Filters) {
            Filters->RemoveProgram(clientId);
        }

        const auto it = Clients.find(clientId);
        if (it == Clients.end()) {
            return;
        }

        const auto client = it->second->GetClient();
        Counters.ActiveClients->Dec();
        Clients.erase(it);

        if (FatalErrorStatus) {
            return;
        }

        for (const auto& column : client->GetColumns()) {
            const auto columnIt = ColumnsDesc.find({ column.Name, column.TypeYson });
            if (columnIt == ColumnsDesc.end()) {
                continue;
            }

            columnIt->second.Clients.erase(client->GetClientId());
            if (columnIt->second.Clients.empty()) {
                FreeColumnIds.emplace_back(columnIt->second.ColumnId);
                ColumnsDesc.erase(columnIt);
            }
        }

        if (auto status = UpdateParser(); status.IsFail()) {
            FatalError(status.AddParentIssue("Failed to update parser after removing client"));
        }
    }

    bool HasClients() const override {
        return !Clients.empty();
    }

    TFormatHandlerStatistic GetStatistics() override {
        TFormatHandlerStatistic statistics;
        if (FatalErrorStatus) {
            return statistics;
        }
        if (Parser) {
            Parser->FillStatistics(statistics);
        }
        if (Filters) {
            Filters->FillStatistics(statistics.FilterStats);
        }
        return statistics;
    }

    void ForceRefresh() override {
        if (Parser && !FatalErrorStatus) {
            Parser->Refresh(true);
        }
    }

protected:
    NActors::TActorId GetSelfId() const override {
        return SelfId();
    }

private:
    void ScheduleRefresh() {
        if (FatalErrorStatus) {
            return;
        }

        if (const auto refreshPeriod = Config.JsonParserConfig.LatencyLimit; !RefreshScheduled && refreshPeriod) {
            RefreshScheduled = true;
            Schedule(refreshPeriod, new NActors::TEvents::TEvWakeup());
        }
    }

    TStatus UpdateParser() {
        TVector<TSchemaColumn> parerSchema;
        parerSchema.reserve(ColumnsDesc.size());
        for (const auto& [columnKey, columnDesc] : ColumnsDesc) {
            parerSchema.emplace_back(TSchemaColumn{ .Name = columnKey.first, .TypeYson = columnDesc.TypeYson });
        }

        if (ParserHandler && parerSchema == ParserHandler->GetColumns()) {
            return TStatus::Success();
        }

        if (Parser) {
            Parser->Refresh(true);
            if (FatalErrorStatus) {
                return *FatalErrorStatus;
            }
        }

        YDB_LOG_DEBUG("UpdateParser to new schema",
            {"logPrefix", LogPrefix},
            {"schemaSize", parerSchema.size()});
        ParserHandler = MakeIntrusive<TParserHandler>(*this, std::move(parerSchema));

        if (const ui64 schemaSize = ParserHandler->GetColumns().size()) {
            if (!Parser) {
                auto newParser = CreateParserForFormat();
                if (newParser.IsFail()) {
                    return newParser;
                }

                Parser = newParser.DetachResult();
                YDB_LOG_DEBUG("Parser was created on new schema",
                    {"logPrefix", LogPrefix},
                    {"schemaSize", schemaSize});
            } else {
                if (auto status = Parser->ChangeConsumer(ParserHandler); status.IsFail()) {
                    return status;
                }

                YDB_LOG_DEBUG("Parser was updated on new schema",
                    {"logPrefix", LogPrefix},
                    {"schemaSize", schemaSize});
            }

            ParserSchemaIndex.resize(MaxColumnId, std::numeric_limits<ui64>::max());
            for (ui64 i = 0; const auto& [_, columnDesc] : ColumnsDesc) {
                ParserSchemaIndex[columnDesc.ColumnId] = i++;
            }
        } else {
            YDB_LOG_INFO("No columns to parse, reset parser",
                {"logPrefix", LogPrefix});
            Parser.Reset();
        }

        return TStatus::Success();
    }

    TValueStatus<ITopicParser::TPtr> CreateParserForFormat() const {
        const auto& counters = Counters.Desc.CopyWithNewMkqlCountersName("row_dispatcher_parser");
        if (Settings.ParsingFormat == "raw") {
            return CreateRawParser(ParserHandler, Config.FunctionRegistry, counters, Config.MemoryQuotaManager);
        }
        if (Settings.ParsingFormat == "json_each_row") {
            auto config = Config.JsonParserConfig;
            config.MemoryQuotaManager = Config.MemoryQuotaManager;
            return CreateJsonParser(ParserHandler, config, counters);
        }
        return TStatus::Fail(EStatusId::INTERNAL_ERROR, TStringBuilder() << "Unsupported parsing format: " << Settings.ParsingFormat);
    }

    void CreateFilters() {
        if (!Filters) {
            auto config = Config.FiltersConfig;
            config.MemoryQuotaManager = Config.MemoryQuotaManager;
            config.ReadGroupCounters = Counters.Desc.ReadGroupSubgroup;
            Filters = CreateTopicFilters(SelfId(), config, Counters.Desc.CountersSubgroup);
        }
    }

    void ProcessData(ui64 numberRows) {
        const auto lastMessageOffset = Parser->GetLastMessageOffset();
        if (!lastMessageOffset) {
            return;
        }

        Y_ENSURE(numberRows <= Offsets.size());
        const ui64 lastOffset = *lastMessageOffset;
        YDB_LOG_TRACE("Send messages to programs",
            {"logPrefix", LogPrefix},
            {"numberRows", numberRows},
            {"firstOffset", Offsets.empty() ? lastOffset : Offsets.front()},
            {"lastOffset", lastOffset});

        if (Filters) {
            Filters->ProcessData(ParserSchemaIndex, Offsets, ParsedData, numberRows, ColumnFailures, Config.JsonParserConfig.SkipErrors);
        }

        for (const auto& [_, client] : Clients) {
            if (client->IsStarted()) {
                YDB_LOG_TRACE("Commit client offset",
                    {"logPrefix", LogPrefix},
                    {"clientId", client->GetClient()->GetClientId()},
                    {"lastOffset", lastOffset});
                client->GetClient()->UpdateClientOffset(lastOffset);
            }
        }
    }

    void FatalError(TStatus status) {
        if (FatalErrorStatus) {
            return;
        }

        FatalErrorStatus = std::move(status);
        YDB_LOG_ERROR("Got fatal error",
            {"logPrefix", LogPrefix},
            {"error", FatalErrorStatus->GetErrorMessage()});

        for (const auto& [_, client] : Clients) {
            if (client->IsAccepted()) {
                client->OnClientError(*FatalErrorStatus);
            }
        }
    }

private:
    const TFormatHandlerConfig Config;
    const TSettings Settings;
    const TString LogPrefix;

    // Columns indexes
    ui64 MaxColumnId = 0;
    TVector<ui64> FreeColumnIds;
    TVector<ui64> ParserSchemaIndex;   // Column id to index in parser schema
    std::map<TColumnKey, TColumnDesc> ColumnsDesc;
    std::unordered_map<NActors::TActorId, TClientHandler::TPtr> Clients;

    // Parser and filters
    ITopicParser::TPtr Parser;
    TParserHandler::TPtr ParserHandler;
    ITopicFilters::TPtr Filters;
    std::optional<ui64> CurrentOffset;

    // Parsed data
    std::span<const ui64> Offsets;
    TVector<std::span<NYql::NUdf::TUnboxedValue>> ParsedData;
    TVector<std::span<const TColumnFailure>> ColumnFailures;
    bool RefreshScheduled = false;
    std::optional<TStatus> FatalErrorStatus;

    // Metrics
    const TCounters Counters;
};

}   // anonymous namespace

//// ITopicFormatHandler::TDestroy

void ITopicFormatHandler::TDestroy::Destroy(ITopicFormatHandler* handler) {
    if (NActors::TlsActivationContext) {
        NActors::TActivationContext::ActorSystem()->Send(handler->GetSelfId(), new NActors::TEvents::TEvPoison());
    } else {
        // Destroy from not AS thread my be caused only in case AS destruction (so handler will be deleted)
    }
}

ITopicFormatHandler::TPtr CreateTopicFormatHandler(const NActors::TActorContext& owner, const TFormatHandlerConfig& config,
    const ITopicFormatHandler::TSettings& settings, const TCountersDesc& counters) {
    const auto handler = new TTopicFormatHandler(config, settings, counters);
    owner.RegisterWithSameMailbox(handler);
    return ITopicFormatHandler::TPtr(handler);
}

TFormatHandlerConfig CreateFormatHandlerConfig(const TRowDispatcherSettings& rowDispatcherConfig,
    const NKikimr::NMiniKQL::IFunctionRegistry* functionRegistry, NActors::TActorId compileServiceId, bool skipJsonErrors) {
    return {
        .FunctionRegistry = functionRegistry,
        .JsonParserConfig = CreateJsonParserConfig(rowDispatcherConfig.GetJsonParser(), functionRegistry, skipJsonErrors),
        .FiltersConfig = { .CompileServiceId = compileServiceId },
        .MemoryQuotaManager = rowDispatcherConfig.GetMemoryQuotaManager(),
    };
}

namespace NTests {

ITopicFormatHandler::TPtr CreateTestFormatHandler(
    const TFormatHandlerConfig& config, const ITopicFormatHandler::TSettings& settings, const TCountersDesc& counters) {
    const auto handler = new TTopicFormatHandler(config, settings, counters);
    NActors::TActivationContext::ActorSystem()->Register(handler);
    return ITopicFormatHandler::TPtr(handler);
}

}   // namespace NTests

}   // namespace NFq::NRowDispatcher
