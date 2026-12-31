#include <ydb/library/yql/dq/expr_nodes/dq_expr_nodes.h>
#include <ydb/library/yql/providers/common/db_id_async_resolver/db_async_resolver.h>
#include <ydb/library/yql/providers/common/pushdown/collection.h>
#include <ydb/library/yql/providers/common/pushdown/physical_opt.h>
#include <ydb/library/yql/providers/dq/common/yql_dq_settings.h>
#include <ydb/library/yql/providers/dq/expr_nodes/dqs_expr_nodes.h>
#include <ydb/library/yql/providers/generic/expr_nodes/yql_generic_expr_nodes.h>
#include <ydb/library/yql/providers/generic/proto/source.pb.h>
#include <ydb/library/yql/providers/generic/provider/yql_generic_predicate_pushdown.h>
#include <ydb/library/yql/providers/generic/provider/yql_generic_provider.h>
#include <ydb/library/yql/providers/generic/provider/yql_generic_state.h>
#include <ydb/library/yql/providers/pq/provider/yql_pq_pushdown.h>

#include <fmt/format.h>
#include <google/protobuf/text_format.h>
#include <library/cpp/random_provider/random_provider.h>
#include <library/cpp/testing/unittest/registar.h>
#include <yql/essentials/ast/yql_ast.h>
#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/dq_integration/yql_dq_integration.h>
#include <yql/essentials/core/services/yql_out_transformers.h>
#include <yql/essentials/core/services/yql_transform_pipeline.h>
#include <yql/essentials/core/yql_graph_transformer.h>
#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/mkql_string_util.h>
#include <yql/essentials/providers/common/provider/yql_provider_names.h>
#include <yql/essentials/providers/common/transform/yql_optimize.h>
#include <yql/essentials/providers/common/udf_resolve/yql_simple_udf_resolver.h>
#include <yql/essentials/providers/result/provider/yql_result_provider.h>
#include <yql/essentials/public/purecalc/purecalc.h>
#include <yql/essentials/sql/sql.h>
#include <yql/essentials/utils/log/log.h>

using namespace NYql;
using namespace NNodes;
using namespace NKikimr::NMiniKQL;
using namespace fmt::literals;

namespace NPushdownTest {
class TInputSpec: public NPureCalc::TInputSpecBase {
public:
    explicit TInputSpec(const TString& columnName) {
        auto type = NYT::TNode::CreateList().Add("OptionalType").Add(NYT::TNode::CreateList().Add("DataType").Add("String"));
        Schemas_.push_back(
            NYT::TNode::CreateList().Add("StructType").Add(NYT::TNode::CreateList().Add(NYT::TNode::CreateList().Add(columnName).Add(type))));
    }

    const TVector<NYT::TNode>& GetSchemas() const override {
        return Schemas_;
    }

private:
    TVector<NYT::TNode> Schemas_;
};

class TOutputSpec: public NPureCalc::TOutputSpecBase {
public:
    TOutputSpec()
        : Schema_(NYT::TNode::CreateList()
                      .Add("StructType")
                      .Add(NYT::TNode::CreateList().Add(
                          NYT::TNode::CreateList().Add("accepted").Add(NYT::TNode::CreateList().Add("DataType").Add("Bool")))))
    {
    }

    const NYT::TNode& GetSchema() const override {
        return Schema_;
    }

private:
    NYT::TNode Schema_;
};

class TConsumer: public NPureCalc::IConsumer<const NUdf::TUnboxedValue*> {
public:
    explicit TConsumer(TVector<bool>& values)
        : Values_(values)
    {
    }

    void OnObject(const NUdf::TUnboxedValue* value) override {
        Values_.push_back(value->GetElement(0).Get<bool>());
    }

    void OnFinish() override {
    }

private:
    TVector<bool>& Values_;
};
}   // namespace NPushdownTest

template <>
struct NYql::NPureCalc::TInputSpecTraits<NPushdownTest::TInputSpec> {
    static constexpr bool IsPartial = false;
    static constexpr bool SupportPushStreamMode = true;
    using TConsumerType = TWorkerHolder<IPushStreamWorker>;

    static TConsumerType MakeConsumer(const NPushdownTest::TInputSpec&, TConsumerType worker) {
        return worker;
    }
};

template <>
struct NYql::NPureCalc::TOutputSpecTraits<NPushdownTest::TOutputSpec> {
    static constexpr bool IsPartial = false;
    static constexpr bool SupportPushStreamMode = true;

    static void SetConsumerToWorker(const NPushdownTest::TOutputSpec&, IPushStreamWorker* worker, TVector<bool>& values) {
        worker->SetConsumer(MakeHolder<NPushdownTest::TConsumer>(values));
    }
};

static bool EvaluatePredicate(const TString& predicate, const TString& columnName, const std::optional<TString>& value) {
    auto factory = NPureCalc::MakeProgramFactory(NPureCalc::TProgramFactoryOptions().SetLLVMSettings("OFF"));
    auto program = [&] {
        try {
            return factory->MakePushStreamProgram(NPushdownTest::TInputSpec{ columnName }, NPushdownTest::TOutputSpec{},
                TStringBuilder() << "SELECT COALESCE(" << predicate << ", FALSE) AS accepted FROM Input;", NPureCalc::ETranslationMode::SQL);
        } catch (const NPureCalc::TCompileError& error) {
            Cerr << "Predicate: " << predicate << "\nIssues: " << error.GetIssues() << Endl;
            throw;
        }
    }();
    TVector<bool> result;
    auto worker = program->Apply(result);
    with_lock(worker->GetScopedAlloc()) {
        NUdf::TUnboxedValue* items = nullptr;
        auto row = worker->GetGraph().GetHolderFactory().CreateDirectArrayHolder(1, items);
        if (value) {
            items[0] = MakeString(*value);
        }
        worker->Push(std::move(row));
        worker->OnFinish();
    }
    UNIT_ASSERT_VALUES_EQUAL(result.size(), 1);
    return result.front();
}

// Template for program to optimize
static constexpr auto ProgramTemplate = R"ast((
(let $data_source (DataSource '"generic" '"test_cluster"))
(let $empty_lambda (lambda '($arg) (Bool '"true")))
(let $table
    (MrTableConcat (Key '('table (String '"test_table"))))
)
(let $read (Read! world $data_source $table))

(let $map_lambda (lambda '($row)
    (OptionalIf
        {lambda_text}
        $row
    )
))
(let $filtered_data (FlatMap (Right! $read) $map_lambda))

(let $resulte_data_sink (DataSink '"result"))
(let $result (ResWrite! (Left! $read) $resulte_data_sink (Key) $filtered_data '('('type))))
(return (Commit! $result $resulte_data_sink))
))ast";

struct TFakeDatabaseResolver: public IDatabaseAsyncResolver {
    NThreading::TFuture<TDatabaseResolverResponse> ResolveIds(const TDatabaseAuthMap& ids) const {
        TDatabaseResolverResponse resp;
        resp.Success = true;
        for (const auto& [databasePair, auth] : ids) {
            const auto& [database, type] = databasePair;
            TDatabaseResolverResponse::TDatabaseDescription& desc = resp.DatabaseDescriptionMap[std::pair(database, type)];
            desc.Database = database;
            desc.Endpoint = "endpoint";
            desc.Host = "host";
            desc.Port = 42;
        }
        return NThreading::MakeFuture(resp);
    }
};

class TListSplitsIteratorMock: public NConnector::IListSplitsStreamIterator {
public:
    TListSplitsIteratorMock() {
    }

    NConnector::TAsyncResult<NConnector::NApi::TListSplitsResponse> ReadNext() override {
        NConnector::TResult<NConnector::NApi::TListSplitsResponse> result;

        if (!Responded_) {
            result.Status = NYdbGrpc::TGrpcStatus();   // OK
            result.Response = NConnector::NApi::TListSplitsResponse();
            result.Response->add_splits();
            Responded_ = true;
        } else {
            result.Status = NYdbGrpc::TGrpcStatus(grpc::StatusCode::OUT_OF_RANGE, "Read EOF");
        }

        return NThreading::MakeFuture<NConnector::TResult<NConnector::NApi::TListSplitsResponse>>(std::move(result));
    }

private:
    bool Responded_ = false;
};

struct TFakeGenericClient: public NConnector::IClient {
    NConnector::TDescribeTableAsyncResult DescribeTable(const NConnector::NApi::TDescribeTableRequest& request, TDuration) override {
        UNIT_ASSERT_VALUES_EQUAL(request.table(), "test_table");
        NConnector::TResult<NConnector::NApi::TDescribeTableResponse> result;
        auto& resp = result.Response.emplace();
        auto& schema = *resp.mutable_schema();

#define PRIMITIVE_TYPE_COL(name, type)                                          \
    {                                                                           \
        auto* col = schema.add_columns();                                       \
        col->set_name("col_" name);                                             \
        auto* t = col->mutable_type();                                          \
        t->set_type_id(Ydb::Type::type);                                        \
    }                                                                           \
    {                                                                           \
        auto* col = schema.add_columns();                                       \
        col->set_name("col_optional_" name);                                    \
        auto* t = col->mutable_type()->mutable_optional_type()->mutable_item(); \
        t->set_type_id(Ydb::Type::type);                                        \
    }

        PRIMITIVE_TYPE_COL("bool", BOOL);
        PRIMITIVE_TYPE_COL("int8", INT8);
        PRIMITIVE_TYPE_COL("uint8", UINT8);
        PRIMITIVE_TYPE_COL("int16", INT16);
        PRIMITIVE_TYPE_COL("uint16", UINT16);
        PRIMITIVE_TYPE_COL("int32", INT32);
        PRIMITIVE_TYPE_COL("uint32", UINT32);
        PRIMITIVE_TYPE_COL("int64", INT64);
        PRIMITIVE_TYPE_COL("uint64", UINT64);
        PRIMITIVE_TYPE_COL("float", FLOAT);
        PRIMITIVE_TYPE_COL("double", DOUBLE);
        PRIMITIVE_TYPE_COL("date", DATE);
        PRIMITIVE_TYPE_COL("datetime", DATETIME);
        PRIMITIVE_TYPE_COL("timestamp", TIMESTAMP);
        PRIMITIVE_TYPE_COL("interval", INTERVAL);
        PRIMITIVE_TYPE_COL("tz_date", TZ_DATE);
        PRIMITIVE_TYPE_COL("tz_datetime", TZ_DATETIME);
        PRIMITIVE_TYPE_COL("tz_timestamp", TZ_TIMESTAMP);
        PRIMITIVE_TYPE_COL("string", STRING);
        PRIMITIVE_TYPE_COL("utf8", UTF8);
        PRIMITIVE_TYPE_COL("yson", YSON);
        PRIMITIVE_TYPE_COL("json", JSON);
        PRIMITIVE_TYPE_COL("uuid", UUID);
        PRIMITIVE_TYPE_COL("json_document", JSON_DOCUMENT);
        PRIMITIVE_TYPE_COL("dynumber", DYNUMBER);

        // Add decimal columns
        {
            auto* col = schema.add_columns();
            col->set_name("col_decimal_precision10_scale0");
            auto* t = col->mutable_type();
            auto* decimalType = t->mutable_decimal_type();
            decimalType->set_precision(10);
            decimalType->set_scale(0);
        }
        {
            auto* col = schema.add_columns();
            col->set_name("col_decimal_precision4_scale2");
            auto* t = col->mutable_type();
            auto* decimalType = t->mutable_decimal_type();
            decimalType->set_precision(4);
            decimalType->set_scale(2);
        }

        return NThreading::MakeFuture<NConnector::TDescribeTableAsyncResult::value_type>(std::move(result));
    }

    NConnector::TListSplitsStreamIteratorAsyncResult ListSplits(const NConnector::NApi::TListSplitsRequest& request, TDuration) override {
        Y_UNUSED(request);

        NConnector::TIteratorResult<NConnector::IListSplitsStreamIterator> iteratorResult{
            NYdbGrpc::TGrpcStatus(),
            std::make_shared<TListSplitsIteratorMock>(),
        };

        return NThreading::MakeFuture<NConnector::TIteratorResult<NConnector::IListSplitsStreamIterator>>(std::move(iteratorResult));
    }

    NConnector::TReadSplitsStreamIteratorAsyncResult ReadSplits(const NConnector::NApi::TReadSplitsRequest& request, TDuration) override {
        Y_UNUSED(request);
        try {
            throw std::runtime_error("ReadSplits unimplemented");
        } catch (...) {
            return NThreading::MakeErrorFuture<NConnector::TReadSplitsStreamIteratorAsyncResult::value_type>(std::current_exception());
        }
    }
};

class TBuildDqSourceSettingsTransformer: public TOptimizeTransformerBase {
public:
    explicit TBuildDqSourceSettingsTransformer(
        TTypeAnnotationContext* types, Generic::TSource* dqSourceSettings, bool* dqSourceSettingsWereBuilt)
        : TOptimizeTransformerBase(types, NLog::EComponent::ProviderGeneric, {})
        , DqSourceSettings_(dqSourceSettings)
        , DqSourceSettingsWereBuilt_(dqSourceSettingsWereBuilt)
    {
        AddHandler(0, TCoRight::Match, "BuildGenericDqSourceSettings", Hndl(&TBuildDqSourceSettingsTransformer::BuildDqSource));
    }

    TMaybeNode<TExprBase> BuildDqSource(TExprBase node, TExprContext& ctx) {
        TCoRight right = node.Cast<TCoRight>();
        TExprBase input = right.Input();
        if (!input.Maybe<TGenReadTable>()) {
            return node;
        }
        auto genericDataSource = Types->DataSourceMap.find(GenericProviderName);
        UNIT_ASSERT(genericDataSource != Types->DataSourceMap.end());
        auto dqIntegration = genericDataSource->second->GetDqIntegration();
        UNIT_ASSERT(dqIntegration);
        auto newRead = dqIntegration->WrapRead(input.Ptr(), ctx, IDqIntegration::TWrapReadSettings{});
        BuildSettings(newRead, dqIntegration, ctx);
        return newRead;
    }

    void BuildSettings(const TExprNode::TPtr& read, IDqIntegration* dqIntegration, TExprContext& ctx) {
        UNIT_ASSERT(!*DqSourceSettingsWereBuilt_);
        // Hack: we need DqSource to build settings:
        // build node, call DqSourceWrap and throw it away
        TDqSourceWrap wrap(read);
        auto dqSourceNode = Build<TDqSource>(ctx, read->Pos()).DataSource(wrap.DataSource()).Settings(wrap.Input()).Done().Ptr();
        ::google::protobuf::Any settings;
        TString sourceType;
        dqIntegration->FillSourceSettings(*dqSourceNode, settings, sourceType, 1, ctx);
        UNIT_ASSERT_STRINGS_EQUAL(sourceType, "PostgreSqlGeneric");
        UNIT_ASSERT(settings.Is<Generic::TSource>());
        settings.UnpackTo(DqSourceSettings_);
        *DqSourceSettingsWereBuilt_ = true;
    }

private:
    Generic::TSource* DqSourceSettings_;
    bool* DqSourceSettingsWereBuilt_;
};

struct TPushdownFixture: public NUnitTest::TBaseFixture {
    TExprContext Ctx;
    TTypeAnnotationContextPtr TypesCtx;

    TGenericState::TPtr GenericState;
    std::shared_ptr<TFakeDatabaseResolver> DatabaseResolver = std::make_shared<TFakeDatabaseResolver>();
    std::shared_ptr<TFakeGenericClient> GenericClient = std::make_shared<TFakeGenericClient>();
    TIntrusivePtr<IDataProvider> GenericDataSource;
    TIntrusivePtr<IDataProvider> GenericDataSink;

    TGatewaysConfig GatewaysCfg;
    IFunctionRegistry::TPtr FunctionRegistry;

    TAutoPtr<IGraphTransformer> Transformer;
    TAutoPtr<IGraphTransformer> BuildDqSourceSettingsTransformer;
    Generic::TSource DqSourceSettings;
    bool DqSourceSettingsWereBuilt = false;

    TExprNode::TPtr InitialExprRoot;
    TExprNode::TPtr ExprRoot;

    TPushdownFixture() {
        Init();
    }

    void Init() {
        TypesCtx = MakeIntrusive<TTypeAnnotationContext>();
        TypesCtx->RandomProvider = CreateDeterministicRandomProvider(1);

        auto functionRegistry = CreateFunctionRegistry(&PrintBackTrace, NKikimr::NMiniKQL::CreateBuiltinRegistry(), false, {})->Clone();
        NKikimr::NMiniKQL::FillStaticModules(*functionRegistry);
        FunctionRegistry = std::move(functionRegistry);

        TypesCtx->UdfResolver = NYql::NCommon::CreateSimpleUdfResolver(FunctionRegistry.Get());
        TypesCtx->UserDataStorage = MakeIntrusive<TUserDataStorage>(nullptr, TUserDataTable(), nullptr, nullptr);

        {
            auto* setting = GatewaysCfg.MutableGeneric()->AddDefaultSettings();
            setting->SetName("UsePredicatePushdown");
            setting->SetValue("true");

            auto* cluster = GatewaysCfg.MutableGeneric()->AddClusterMapping();
            cluster->SetName("test_cluster");
            cluster->SetKind(NYql::EGenericDataSourceKind::POSTGRESQL);
            cluster->MutableEndpoint()->set_host("host");
            cluster->MutableEndpoint()->set_port(42);
            cluster->MutableCredentials()->mutable_basic()->set_username("user");
            cluster->MutableCredentials()->mutable_basic()->set_password("password");
            cluster->SetDatabaseName("database");
            cluster->SetProtocol(NYql::EGenericProtocol::NATIVE);
        }

        GenericState = MakeIntrusive<TGenericState>(
            TypesCtx.Get(), FunctionRegistry.Get(), DatabaseResolver, nullptr, GenericClient, GatewaysCfg.GetGeneric());

        GenericDataSource = CreateGenericDataSource(GenericState);
        GenericDataSink = CreateGenericDataSink(GenericState);

        TypesCtx->AddDataSource(GenericProviderName, GenericDataSource);
        TypesCtx->AddDataSink(GenericProviderName, GenericDataSink);

        {
            auto writerFactory = []() {
                return CreateYsonResultWriter(NYson::EYsonFormat::Binary);
            };
            auto cfg = MakeIntrusive<TResultProviderConfig>(
                *TypesCtx, *FunctionRegistry, IDataProvider::EResultFormat::Yson, ToString((ui32)NYson::EYsonFormat::Binary), writerFactory);
            auto resultProvider = CreateResultProvider(cfg);
            TypesCtx->AddDataSink(ResultProviderName, resultProvider);
        }

        Transformer = TTransformationPipeline(TypesCtx)
                          .AddServiceTransformers()
                          .Add(TExprLogTransformer::Sync("Expr", NLog::EComponent::Core, NLog::ELevel::DEBUG), "LogExpr")
                          .AddPreTypeAnnotation()
                          .AddExpressionEvaluation(*FunctionRegistry)
                          .AddIOAnnotation()
                          .AddTypeAnnotation()
                          .AddPostTypeAnnotation()
                          .Add(TExprLogTransformer::Sync("Expr to optimize", NLog::EComponent::Core, NLog::ELevel::DEBUG), "LogExpr")
                          .AddOptimization(false, false)
                          .Add(TExprLogTransformer::Sync("Optimized expr", NLog::EComponent::Core, NLog::ELevel::DEBUG), "LogExpr")
                          .Build();

        TAutoPtr<IGraphTransformer> buildTransformer =
            new TBuildDqSourceSettingsTransformer(TypesCtx.Get(), &DqSourceSettings, &DqSourceSettingsWereBuilt);
        BuildDqSourceSettingsTransformer =
            TTransformationPipeline(TypesCtx)
                .AddServiceTransformers()
                .Add(buildTransformer, "BuildDqSourceSettings")
                .Add(TExprLogTransformer::Sync("Built settings", NLog::EComponent::Core, NLog::ELevel::DEBUG), "LogExpr")
                .Build();

        NLog::YqlLogger().ResetBackend(CreateLogBackend("cerr"));
        NLog::YqlLogger().SetComponentLevel(NLog::EComponent::Core, NLog::ELevel::TRACE);
        NLog::YqlLogger().SetComponentLevel(NLog::EComponent::ProviderCommon, NLog::ELevel::TRACE);
        NLog::YqlLogger().SetComponentLevel(NLog::EComponent::ProviderGeneric, NLog::ELevel::TRACE);
    }

    void Transform(const TString& program) {
        Cerr << "Initial program:\n" << program << Endl;
        TAstParseResult astRes = ParseAst(program);
        UNIT_ASSERT_C(astRes.IsOk(), astRes.Issues.ToString());
        UNIT_ASSERT_C(CompileExpr(*astRes.Root, InitialExprRoot, Ctx, nullptr, nullptr), astRes.Issues.ToString());

        ExprRoot = InitialExprRoot;
        auto status = SyncTransform(*Transformer, ExprRoot, Ctx);
        UNIT_ASSERT_C(status == IGraphTransformer::TStatus::Ok, Ctx.IssueManager.GetIssues().ToString());
    }

    void BuildDqSourceSettings() {
        auto root = ExprRoot;
        auto status = SyncTransform(*BuildDqSourceSettingsTransformer, root, Ctx);
        UNIT_ASSERT_C(status == IGraphTransformer::TStatus::Ok, Ctx.IssueManager.GetIssues().ToString());
        UNIT_ASSERT(DqSourceSettingsWereBuilt);
        Cerr << "Dq source filter settings:\n" << DqSourceSettings.select().where().Utf8DebugString() << Endl;
    }

    const NConnector::NApi::TPredicate& BuildProtoFilterFromProgram(const TString& program) {
        Transform(program);
        BuildDqSourceSettings();
        return DqSourceSettings.select().where().filter_typed();
    }

    static TString ProgramFromLambda(const TString& lambdaText) {
        return fmt::format(ProgramTemplate, "lambda_text"_a = lambdaText);
    }

    const NConnector::NApi::TPredicate& BuildProtoFilterFromLambda(const TString& lambdaText) {
        return BuildProtoFilterFromProgram(ProgramFromLambda(lambdaText));
    }

    void AssertFilter(const TString& lambdaText, const TString& filterText) {
        const auto& filter = BuildProtoFilterFromLambda(lambdaText);
        NConnector::NApi::TPredicate expectedFilter;
        UNIT_ASSERT_C(google::protobuf::TextFormat::ParseFromString(filterText, &expectedFilter), expectedFilter.InitializationErrorString());
        UNIT_ASSERT_STRINGS_EQUAL(filter.Utf8DebugString(), expectedFilter.Utf8DebugString());
    }

    void AssertNoPush(const TString& lambdaText) {
        BuildProtoFilterFromLambda(lambdaText);
        UNIT_ASSERT(!DqSourceSettings.select().where().has_filter_typed());
    }

    void AssertPushdownPreservesMatch(
        const TString& lambdaText, const TString& originalPredicate, const TString& columnName, const std::optional<TString>& value) {
        // These rows must be accepted by the original expression. A source filter
        // may admit extra rows, but must never discard a matching row.
        UNIT_ASSERT(EvaluatePredicate(originalPredicate, columnName, value));
        Transform(ProgramFromLambda(lambdaText));
        TExprNode::TPtr filter;
        TExprNode::TPtr rowArgument;
        VisitExpr(ExprRoot, [&](const TExprNode::TPtr& node) {
            if (node->IsCallable("OptionalIf") && node->ChildrenSize() == 2 && node->Child(1)->IsArgument()) {
                UNIT_ASSERT_C(!filter, "Expected one row filter in this single-input fixture");
                filter = node->HeadPtr();
                rowArgument = node->ChildPtr(1);
            }
            return true;
        });
        UNIT_ASSERT(filter);
        const TExprBase row(rowArgument);
        NPushdown::TPredicateNode predicate{ TExprBase(filter) };
        NPushdown::CollectPredicates(Ctx, TExprBase(filter), predicate, row, TExprBase(filter), NPq::TCommonPushdownSettings{});
        if (!predicate.CanBePushed) {
            return;   // Keeping the original local predicate is a valid fallback.
        }
        NConnector::NApi::TPredicate proto;
        TStringBuilder error;
        UNIT_ASSERT_C(SerializeFilterPredicate(Ctx, TExprBase(filter), row.Cast<TCoArgument>(), &proto, error), error);
        const TString pushedPredicate = FormatPredicate(proto);
        UNIT_ASSERT_C(EvaluatePredicate(pushedPredicate, columnName, value), "Pushed filter discarded a matching row: " << pushedPredicate);
    }
};

struct TJsonPushdownFixture: public NUnitTest::TBaseFixture {
    TExprContext Ctx;
    TPosition Pos;
    TCoArgument Row{ Ctx.NewArgument(Pos, "row") };
    TExprNode::TPtr Doc = Ctx.NewCallable(Pos, "Member", { Row.Ptr(), Ctx.NewAtom(Pos, "doc") });
    TExprNode::TPtr Variables = Ctx.NewCallable(Pos, "EmptyDict", {});
    TExprNode::TPtr Null = Ctx.NewCallable(Pos, "Null", {});
    TExprNode::TPtr DefaultMode = Ctx.NewAtom(Pos, "DefaultValue");
    TExprNode::TPtr NullMode = Ctx.NewAtom(Pos, "Null");

    TExprNode::TPtr Utf8(TStringBuf value) {
        return Ctx.NewCallable(Pos, "Utf8", { Ctx.NewAtom(Pos, value) });
    }

    TExprNode::TPtr Value(const TExprNode::TPtr& input, TStringBuf type = {}) {
        TExprNode::TListType args{ input, Utf8("$.score"), Variables, DefaultMode, Null, DefaultMode, Null };
        if (type) {
            args.push_back(Ctx.NewCallable(Pos, "DataType", { Ctx.NewAtom(Pos, type) }));
        }
        return Ctx.NewCallable(Pos, "JsonValue", std::move(args));
    }

    TExprNode::TPtr Query() {
        return Ctx.NewCallable(Pos, "JsonQuery", { Doc, Utf8("$.item"), Variables, Ctx.NewAtom(Pos, "NoWrap"), NullMode, NullMode });
    }

    TExprNode::TPtr Exists(TStringBuf onError) {
        auto handler = Ctx.NewCallable(Pos, "Just", { Ctx.NewCallable(Pos, "Bool", { Ctx.NewAtom(Pos, onError) }) });
        return Ctx.NewCallable(Pos, "JsonExists", { Doc, Utf8("$.item"), Variables, handler });
    }

    void AssertUnsupported(const TExprNode::TPtr& node, TStringBuf reason) {
        const TExprBase expr(node);
        NPushdown::TPredicateNode predicate(expr);
        NPushdown::CollectPredicates(Ctx, expr, predicate, Row, expr, NPq::TCommonPushdownSettings{});
        UNIT_ASSERT(!predicate.CanBePushed);
        UNIT_ASSERT(!NPushdown::TestExprForPushdown(Ctx, Row, expr, NPq::TCommonPushdownSettings{}));
        NConnector::NApi::TPredicate proto;
        TStringBuilder error;
        UNIT_ASSERT(!SerializeFilterPredicate(Ctx, expr, Row, &proto, error));
        UNIT_ASSERT_C(error.Contains(reason), error);
    }
};

Y_UNIT_TEST_SUITE_F(JsonPushdownTest, TJsonPushdownFixture) {
    Y_UNIT_TEST(NestedQueryAndValue) {
        const TExprBase value(Value(Query(), "Int32"));
        NPq::TCommonPushdownSettings settings;
        UNIT_ASSERT(NPushdown::TestExprForPushdown(Ctx, Row, value, settings));
        settings.Enable(NPushdown::TSettings::EFeatureFlag::JsonPassthrough, false);
        UNIT_ASSERT(!NPushdown::TestExprForPushdown(Ctx, Row, value, settings));

        const auto limit = Ctx.NewCallable(Pos, "Int32", { Ctx.NewAtom(Pos, "10") });
        const TExprBase comparison(Ctx.NewCallable(Pos, ">", { value.Ptr(), limit }));
        NConnector::NApi::TPredicate proto;
        TStringBuilder error;
        UNIT_ASSERT_C(SerializeFilterPredicate(Ctx, comparison, Row, &proto, error), error);
        const auto& json = proto.comparison().left_value().json_value();
        UNIT_ASSERT(json.returning_type().type_id() == Ydb::Type::INT32);
        UNIT_ASSERT_STRINGS_EQUAL(json.json_path().typed_value().value().text_value(), "$.score");
        const auto& query = json.json().json_query();
        UNIT_ASSERT_STRINGS_EQUAL(query.json().column(), "doc");
        UNIT_ASSERT_STRINGS_EQUAL(query.json_path().typed_value().value().text_value(), "$.item");
        UNIT_ASSERT_STRINGS_EQUAL(FormatPredicate(proto), R"sql((JSON_VALUE(JSON_QUERY(`doc`,"$.item"),"$.score" RETURNING Int32) > 10))sql");
    }

    Y_UNIT_TEST(DefaultValueType) {
        const auto text = Utf8("high");
        const TExprBase comparison(Ctx.NewCallable(Pos, "==", { Value(Doc), text }));
        NConnector::NApi::TPredicate proto;
        TStringBuilder error;
        UNIT_ASSERT_C(SerializeFilterPredicate(Ctx, comparison, Row, &proto, error), error);
        UNIT_ASSERT(!proto.comparison().left_value().json_value().has_returning_type());
        UNIT_ASSERT_STRINGS_EQUAL(FormatPredicate(proto), R"sql((JSON_VALUE(`doc`,"$.score") = "high"))sql");
    }

    Y_UNIT_TEST(ReturningDateTypes) {
        for (const TString type : { "Date", "Date32", "Datetime", "Datetime64", "Timestamp", "Timestamp64" }) {
            const TExprBase value(Value(Doc, type));
            UNIT_ASSERT(NPushdown::TestExprForPushdown(Ctx, Row, value, NPq::TCommonPushdownSettings{}));
            const auto other = Ctx.NewCallable(Pos, "Member", { Row.Ptr(), Ctx.NewAtom(Pos, "cutoff") });
            const TExprBase comparison(Ctx.NewCallable(Pos, ">", { value.Ptr(), other }));
            NConnector::NApi::TPredicate proto;
            TStringBuilder error;
            UNIT_ASSERT_C(SerializeFilterPredicate(Ctx, comparison, Row, &proto, error), error);
            UNIT_ASSERT_STRINGS_EQUAL(FormatPredicate(proto), "(JSON_VALUE(`doc`,\"$.score\" RETURNING " + type + ") > `cutoff`)");
        }
    }

    Y_UNIT_TEST(ExistsWithFalseOnError) {
        const TExprBase exists(Exists("false"));
        NPushdown::TPredicateNode predicate(exists);
        NPushdown::CollectPredicates(Ctx, exists, predicate, Row, exists, NPq::TCommonPushdownSettings{});
        UNIT_ASSERT(predicate.CanBePushed);
        NConnector::NApi::TPredicate proto;
        TStringBuilder error;
        UNIT_ASSERT_C(SerializeFilterPredicate(Ctx, exists, Row, &proto, error), error);
        UNIT_ASSERT(proto.bool_expression().value().has_json_exists());
        UNIT_ASSERT_STRINGS_EQUAL(FormatPredicate(proto), R"sql(JSON_EXISTS(`doc`,"$.item"))sql");
    }

    Y_UNIT_TEST(UnsupportedOptions) {
        const auto value = Value(Doc);
        const auto query = Query();
        AssertUnsupported(Ctx.ChangeChild(*value, TCoJsonValue::idx_OnEmptyMode, Ctx.NewAtom(Pos, "Error")), "EmptyMode");
        AssertUnsupported(Ctx.ChangeChild(*value, TCoJsonValue::idx_OnErrorMode, Ctx.NewAtom(Pos, "Error")), "ErrorMode");
        AssertUnsupported(Ctx.ChangeChild(*value, TCoJsonValue::idx_OnEmpty, Utf8("missing")), "OnEmpty");
        AssertUnsupported(Ctx.ChangeChild(*value, TCoJsonValue::idx_OnError, Utf8("invalid")), "OnError");
        AssertUnsupported(Ctx.ChangeChild(*query, TCoJsonQuery::idx_WrapMode, Ctx.NewAtom(Pos, "Wrap")), "WrapMode");
        AssertUnsupported(Ctx.ChangeChild(*query, TCoJsonQuery::idx_OnEmpty, Ctx.NewAtom(Pos, "EmptyArray")), "OnEmpty");
        AssertUnsupported(Ctx.ChangeChild(*query, TCoJsonQuery::idx_OnError, Ctx.NewAtom(Pos, "Error")), "OnError");
        AssertUnsupported(Exists("true"), "OnError");
        const auto boolType = Ctx.NewCallable(Pos, "DataType", { Ctx.NewAtom(Pos, "Bool") });
        const auto unknown = Ctx.NewCallable(Pos, "Nothing", { Ctx.NewCallable(Pos, "OptionalType", { boolType }) });
        AssertUnsupported(Ctx.NewCallable(Pos, "JsonExists", { Doc, Utf8("$.item"), Variables, unknown }), "OnError");
        AssertUnsupported(Ctx.NewCallable(Pos, "JsonExists", { Doc, Utf8("$.item"), Variables }), "OnError");
        const auto pair = Ctx.NewList(Pos, { Ctx.NewAtom(Pos, "x"), Utf8("key") });
        AssertUnsupported(Ctx.ChangeChild(*value, TCoJsonQueryBase::idx_Variables, Ctx.NewCallable(Pos, "AsDict", { pair })), "PASSING");
    }
}

Y_UNIT_TEST_SUITE_F(PushdownTest, TPushdownFixture) {
    Y_UNIT_TEST(ListLookupComparison) {
        const TPosition pos;
        const TCoArgument row(Ctx.NewArgument(pos, "row"));
        const auto items = Ctx.NewCallable(pos, "Member", { row.Ptr(), Ctx.NewAtom(pos, "items") });
        const auto collection = Ctx.NewCallable(pos, "ToIndexDict", { items });
        const auto index = Ctx.NewCallable(pos, "Uint64", { Ctx.NewAtom(pos, "1") });
        const TExprBase lookup(Ctx.NewCallable(pos, "Lookup", { collection, index }));
        NPq::TCommonPushdownSettings settings;
        UNIT_ASSERT(NPushdown::TestExprForPushdown(Ctx, row, lookup, settings));

        const auto value = Ctx.NewCallable(pos, "Int32", { Ctx.NewAtom(pos, "42") });
        const TExprBase comparison(Ctx.NewCallable(pos, "==", { lookup.Ptr(), value }));
        NConnector::NApi::TPredicate proto;
        TStringBuilder error;
        UNIT_ASSERT_C(SerializeFilterPredicate(Ctx, comparison, row, &proto, error), error);
        const auto& list = proto.comparison().left_value().list_lookup();
        UNIT_ASSERT_STRINGS_EQUAL(list.collection().column(), "items");
        UNIT_ASSERT(list.index().typed_value().type().type_id() == Ydb::Type::UINT64);
        UNIT_ASSERT_VALUES_EQUAL(list.index().typed_value().value().uint64_value(), 1);
        UNIT_ASSERT_STRINGS_EQUAL(FormatPredicate(proto), "((`items`)[1] = 42)");

        settings.Enable(NPushdown::TSettings::EFeatureFlag::ListOperators, false);
        UNIT_ASSERT(!NPushdown::TestExprForPushdown(Ctx, row, lookup, settings));
    }

    Y_UNIT_TEST(BooleanListLookupWithColumnIndex) {
        const TPosition pos;
        const TCoArgument row(Ctx.NewArgument(pos, "row"));
        const auto flags = Ctx.NewCallable(pos, "Member", { row.Ptr(), Ctx.NewAtom(pos, "flags") });
        const auto collection = Ctx.NewCallable(pos, "ToIndexDict", { flags });
        const auto index = Ctx.NewCallable(pos, "Member", { row.Ptr(), Ctx.NewAtom(pos, "idx") });
        const TExprBase lookup(Ctx.NewCallable(pos, "Lookup", { collection, index }));
        NPushdown::TPredicateNode predicate(lookup);
        NPushdown::CollectPredicates(Ctx, lookup, predicate, row, lookup, NPq::TCommonPushdownSettings{});
        UNIT_ASSERT(predicate.CanBePushed);

        NConnector::NApi::TPredicate proto;
        TStringBuilder error;
        UNIT_ASSERT_C(SerializeFilterPredicate(Ctx, lookup, row, &proto, error), error);
        const auto& list = proto.bool_expression().value().list_lookup();
        UNIT_ASSERT_STRINGS_EQUAL(list.collection().column(), "flags");
        UNIT_ASSERT_STRINGS_EQUAL(list.index().column(), "idx");
        UNIT_ASSERT_STRINGS_EQUAL(FormatPredicate(proto), "(`flags`)[`idx`]");
    }

    Y_UNIT_TEST(ListHeadPushdown) {
        const TPosition pos;
        const TCoArgument row(Ctx.NewArgument(pos, "row"));
        const auto* listType = Ctx.MakeType<TListExprType>(Ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Bool));
        const auto flags = Ctx.NewCallable(pos, "Member", { row.Ptr(), Ctx.NewAtom(pos, "flags") });
        flags->SetTypeAnn(listType);
        const auto optionalFlags = Ctx.NewCallable(pos, "Member", { row.Ptr(), Ctx.NewAtom(pos, "optional_flags") });
        optionalFlags->SetTypeAnn(Ctx.MakeType<TOptionalExprType>(listType));
        const auto arg = Ctx.NewArgument(pos, "x");
        const auto lambda = Ctx.NewLambda(pos, Ctx.NewArguments(pos, { arg }), Ctx.NewCallable(pos, "Head", { arg }));

        const auto check = [&](const TExprBase& expr, const TString& column) {
            NPq::TCommonPushdownSettings settings;
            NPushdown::TPredicateNode predicate(expr);
            NPushdown::CollectPredicates(Ctx, expr, predicate, row, expr, settings);
            UNIT_ASSERT(predicate.CanBePushed);
            NConnector::NApi::TPredicate proto;
            TStringBuilder error;
            UNIT_ASSERT_C(SerializeFilterPredicate(Ctx, expr, row, &proto, error), error);
            const auto& lookup = proto.bool_expression().value().list_lookup();
            UNIT_ASSERT_STRINGS_EQUAL(lookup.collection().column(), column);
            const auto& index = lookup.index().typed_value();
            UNIT_ASSERT(index.type().type_id() == Ydb::Type::UINT64);
            UNIT_ASSERT(index.value().has_uint64_value());
            UNIT_ASSERT_VALUES_EQUAL(index.value().uint64_value(), 0);
            UNIT_ASSERT_STRINGS_EQUAL(FormatPredicate(proto), "(`" + column + "`)[0]");

            settings.Enable(NPushdown::TSettings::EFeatureFlag::ListOperators, false);
            UNIT_ASSERT(!NPushdown::TestExprForPushdown(Ctx, row, expr, settings));
        };
        check(TExprBase(Ctx.NewCallable(pos, "Head", { flags })), "flags");
        check(TExprBase(Ctx.NewCallable(pos, "FlatMap", { optionalFlags, lambda })), "optional_flags");

        const NPq::TCommonPushdownSettings settings;
        const auto lists = Ctx.NewCallable(pos, "Member", { row.Ptr(), Ctx.NewAtom(pos, "lists") });
        lists->SetTypeAnn(Ctx.MakeType<TListExprType>(listType));
        const TExprBase flatten(Ctx.NewCallable(pos, "FlatMap", { lists, lambda }));
        UNIT_ASSERT(!NPushdown::TestExprForPushdown(Ctx, row, flatten, settings));
        const auto reversed = Ctx.NewCallable(pos, "Reverse", { flags });
        const TExprBase unsupported(Ctx.NewCallable(pos, "Head", { reversed }));
        UNIT_ASSERT(!NPushdown::TestExprForPushdown(Ctx, row, unsupported, settings));
    }

    Y_UNIT_TEST(ListHeadPartialAndPushdown) {
        const TPosition pos;
        const TCoArgument row(Ctx.NewArgument(pos, "row"));
        const auto flags = Ctx.NewCallable(pos, "Member", { row.Ptr(), Ctx.NewAtom(pos, "flags") });
        const auto head = Ctx.NewCallable(pos, "Head", { flags });
        const auto enabled = Ctx.NewCallable(pos, "Member", { row.Ptr(), Ctx.NewAtom(pos, "enabled") });
        const auto unsupported = Ctx.NewCallable(pos, "HasItems", { flags });
        const auto condition = Ctx.NewCallable(pos, "And", { head, unsupported, enabled });
        auto body = Ctx.NewCallable(pos, "OptionalIf", { condition, row.Ptr() });
        const TCoLambda lambda(Ctx.NewLambda(pos, Ctx.NewArguments(pos, { row.Ptr() }), std::move(body)));
        const auto pushed = NPushdown::MakePushdownNode(lambda, Ctx, lambda.Pos(), NPq::TCommonPushdownSettings{});
        UNIT_ASSERT(!pushed.IsEmpty());
        NConnector::NApi::TPredicate proto;
        TStringBuilder error;
        UNIT_ASSERT_C(SerializeFilterPredicate(Ctx, pushed.ExprNode.Cast(), row, &proto, error), error);
        UNIT_ASSERT_STRINGS_EQUAL(FormatPredicate(proto), "((`flags`)[0] AND `enabled`)");
    }

    Y_UNIT_TEST(DictLookupPushdown) {
        const TPosition pos;
        const TCoArgument row(Ctx.NewArgument(pos, "row"));
        const auto dict = Ctx.NewCallable(pos, "Member", { row.Ptr(), Ctx.NewAtom(pos, "flags") });
        const auto key = Ctx.NewCallable(pos, "String", { Ctx.NewAtom(pos, "active") });
        const TExprBase lookup(Ctx.NewCallable(pos, "Lookup", { dict, key }));
        NPq::TCommonPushdownSettings settings;
        NPushdown::TPredicateNode predicate(lookup);
        NPushdown::CollectPredicates(Ctx, lookup, predicate, row, lookup, settings);
        UNIT_ASSERT(predicate.CanBePushed);

        NConnector::NApi::TPredicate proto;
        TStringBuilder error;
        UNIT_ASSERT_C(SerializeFilterPredicate(Ctx, lookup, row, &proto, error), error);
        const auto& expr = proto.bool_expression().value();
        UNIT_ASSERT(expr.has_dict_lookup());
        UNIT_ASSERT_STRINGS_EQUAL(expr.dict_lookup().collection().column(), "flags");
        const auto& index = expr.dict_lookup().index().typed_value();
        UNIT_ASSERT(index.type().type_id() == Ydb::Type::STRING);
        UNIT_ASSERT_STRINGS_EQUAL(index.value().bytes_value(), "active");
        UNIT_ASSERT_STRINGS_EQUAL(FormatPredicate(proto), R"sql((`flags`)["active"])sql");

        settings.Enable(NPushdown::TSettings::EFeatureFlag::ListOperators, false);
        UNIT_ASSERT(!NPushdown::TestExprForPushdown(Ctx, row, lookup, settings));
    }

    Y_UNIT_TEST(UnsupportedLookupsStayLocal) {
        const TPosition pos;
        const TCoArgument row(Ctx.NewArgument(pos, "row"));
        const auto items = Ctx.NewCallable(pos, "Member", { row.Ptr(), Ctx.NewAtom(pos, "items") });
        const auto collection = Ctx.NewCallable(pos, "ToIndexDict", { items });
        const auto length = Ctx.NewCallable(pos, "Length", { items });
        const TExprBase unsupportedIndex(Ctx.NewCallable(pos, "Lookup", { collection, length }));
        const auto dict = Ctx.NewCallable(pos, "Member", { row.Ptr(), Ctx.NewAtom(pos, "dict") });
        const TExprBase unsupportedKey(Ctx.NewCallable(pos, "Lookup", { dict, length }));
        const auto key = Ctx.NewCallable(pos, "String", { Ctx.NewAtom(pos, "key") });
        const auto asDict = Ctx.NewCallable(pos, "AsDict", { Ctx.NewList(pos, { key, length }) });
        const TExprBase unsupportedDict(Ctx.NewCallable(pos, "Lookup", { asDict, key }));
        const NPq::TCommonPushdownSettings settings;
        UNIT_ASSERT(!NPushdown::TestExprForPushdown(Ctx, row, unsupportedIndex, settings));
        UNIT_ASSERT(!NPushdown::TestExprForPushdown(Ctx, row, unsupportedKey, settings));
        UNIT_ASSERT(!NPushdown::TestExprForPushdown(Ctx, row, unsupportedDict, settings));
    }

    Y_UNIT_TEST(LikePushdownPreservesNullForFoldedPattern) {
        AssertPushdownPreservesMatch(R"ast(
            (Not (Apply
                (AssumeStrict (Udf '"Re2.Match" '(
                    (Apply (Udf '"Re2.PatternFromLike") (SafeCast (String '"abc%x%") (DataType '"String")))
                    (NamedApply (Udf '"Re2.Options") '()
                        (AsStruct '('"CaseSensitive" (Bool '"true"))))
                )))
                (Member $row '"col_optional_string")
            ))
        )ast", R"sql(col_optional_string NOT LIKE CAST("abc%x%" AS String))sql", "col_optional_string", std::nullopt);
    }

    Y_UNIT_TEST(LikePushdownPreservesPositionalRegexpOptions) {
        AssertPushdownPreservesMatch(R"ast(
            (Apply
                (Udf '"Re2.Match" '(
                    (Apply (Udf '"Re2.PatternFromLike") (String '"_%_"))
                    (NamedApply (Udf '"Re2.Options") '((Bool '"false"))
                        (AsStruct '('"CaseSensitive" (Bool '"true"))))
                ))
                (Member $row '"col_string")
            )
        )ast", R"sql(Re2::Match(Udf(Re2::PatternFromLike)("_%_"), Re2::Options(false, true AS CaseSensitive))(col_string))sql", "col_string",
            TString("\xC3\xA9"));   // Two bytes, one Unicode character.
    }

    Y_UNIT_TEST(LikePushdownPreservesCustomEscape) {
        AssertPushdownPreservesMatch(R"ast(
            (Apply
                (Udf '"Re2.Match" '(
                    (Apply (Udf '"Re2.PatternFromLike") (String '"_!_") (String '"!"))
                    (NamedApply (Udf '"Re2.Options") '()
                        (AsStruct '('"CaseSensitive" (Bool '"true"))))
                ))
                (Member $row '"col_string")
            )
        )ast", R"sql(Re2::Match(Udf(Re2::PatternFromLike)("_!_", "!"), Re2::Options(true AS CaseSensitive))(col_string))sql", "col_string",
            TString("a_"));
    }

    Y_UNIT_TEST(NoFilter) {
        AssertNoPush(R"ast((Bool '"true"))ast");   // Note that R"ast()ast" is empty string!
    }

    Y_UNIT_TEST(Equal) {
        AssertFilter(
            // Note that R"ast()ast" is empty string!
            R"ast((== (Member $row '"col_int16") (Int16 '42)))ast", R"pb(
                comparison {
                  operation: EQ
                  left_value { column: "col_int16" }
                  right_value {
                    typed_value {
                      type { type_id: INT16 }
                      value { int32_value: 42 }
                    }
                  }
                }
            )pb");
    }

    Y_UNIT_TEST(NotEqualInt32Int64) {
        AssertFilter(
            // Note that R"ast()ast" is empty string!
            R"ast(
                (Coalesce
                    (!= (Member $row '"col_optional_uint64") (Member $row '"col_uint32"))
                    (Bool '"false")
                )
                )ast", R"pb(
                comparison {
                  operation: NE
                  left_value { column: "col_optional_uint64" }
                  right_value { column: "col_uint32" }
                }
            )pb");
    }

    Y_UNIT_TEST(TrueCoalesce) {
        AssertFilter(
            // Note that R"ast()ast" is empty string!
            R"ast(
                (Coalesce
                    (!= (Member $row '"col_optional_uint64") (Member $row '"col_uint32"))
                    (Bool '"true")
                )
                )ast", R"pb(
                coalesce {
                  operands {
                    comparison {
                      operation: NE
                      left_value { column: "col_optional_uint64" }
                      right_value { column: "col_uint32" }
                    }
                  }
                  operands {
                    bool_expression {
                      value {
                        typed_value {
                          type { type_id: BOOL }
                          value { bool_value: true }
                        }
                      }
                    }
                  }
                }
            )pb");
    }

    Y_UNIT_TEST(CmpInt16AndInt32) {
        AssertFilter(
            // Note that R"ast()ast" is empty string!
            R"ast(
                (<= (Member $row '"col_int32") (Member $row '"col_int16"))
                )ast", R"pb(
                comparison {
                  operation: LE
                  left_value { column: "col_int32" }
                  right_value { column: "col_int16" }
                }
            )pb");
    }

    Y_UNIT_TEST(PartialAnd) {
        AssertFilter(
            // Note that R"ast()ast" is empty string!
            // Unwrap must be excluded from pushdown, but the other parts of "And" statement - not
            R"ast(
                (Coalesce
                    (And
                        (Or
                            (Not (Member $row '"col_bool"))
                            (== (* (Member $row '"col_int64") (Member $row '"col_int32")) (Int64 '42))
                        )
                        (< (Unwrap (/ (Int64 '42) (Member $row '"col_int64"))) (Int64 '10))
                        (>= (Member $row '"col_uint32") (- (Uint32 '15) (Uint32 '1)))
                    )
                    (Bool '"false")
                )
                )ast", R"pb(
                conjunction {
                  operands {
                    disjunction {
                      operands { negation { operand { bool_expression: { value { column: "col_bool" } } } } }
                      operands {
                        comparison {
                          operation: EQ
                          left_value {
                            arithmetical_expression {
                              operation: MUL
                              left_value { column: "col_int64" }
                              right_value { column: "col_int32" }
                            }
                          }
                          right_value {
                            typed_value {
                              type { type_id: INT64 }
                              value { int64_value: 42 }
                            }
                          }
                        }
                      }
                    }
                  }
                  operands {
                    comparison {
                      operation: GE
                      left_value { column: "col_uint32" }
                      right_value {
                        arithmetical_expression {
                          operation: SUB
                          left_value {
                            typed_value {
                              type { type_id: UINT32 }
                              value { uint32_value: 15 }
                            }
                          }
                          right_value {
                            typed_value {
                              type { type_id: UINT32 }
                              value { uint32_value: 1 }
                            }
                          }
                        }
                      }
                    }
                  }
                }
            )pb");
    }

    Y_UNIT_TEST(PartialAndOneBranchPushdownable) {
        AssertFilter(
            // Note that R"ast()ast" is empty string!
            // Unwrap must be excluded from pushdown, but the other part of "And" statement - not.
            // So we expect only one branch of "And" to be pushed down.
            R"ast(
                (Coalesce
                    (And
                        (< (Unwrap (/ (Int64 '42) (Member $row '"col_int64"))) (Int64 '10))
                        (>= (Member $row '"col_uint32") (Uint32 '15))
                    )
                    (Bool '"false")
                )
                )ast", R"pb(
                comparison {
                  operation: GE
                  left_value { column: "col_uint32" }
                  right_value {
                    typed_value {
                      type { type_id: UINT32 }
                      value { uint32_value: 15 }
                    }
                  }
                }
            )pb");
    }

    Y_UNIT_TEST(NotNull) {
        AssertFilter(
            // Note that R"ast()ast" is empty string!
            R"ast(
                (Exists
                    (Member $row '"col_optional_utf8")
                )
                )ast", R"pb(
                is_not_null { value { column: "col_optional_utf8" } }
            )pb");
    }

    Y_UNIT_TEST(NotNullForDatetime) {
        AssertFilter(
            // Note that R"ast()ast" is empty string!
            R"ast(
                (Exists
                    (Member $row '"col_optional_tz_datetime")
                )
                )ast", R"pb(
                is_not_null { value { column: "col_optional_tz_datetime" } }
            )pb");
    }

    Y_UNIT_TEST(IsNull) {
        AssertFilter(
            // Note that R"ast()ast" is empty string!
            R"ast(
                (Not
                    (Exists
                        (Member $row '"col_optional_utf8")
                    )
                )
                )ast", R"pb(
                is_null { value { column: "col_optional_utf8" } }
            )pb");
    }

    Y_UNIT_TEST(StringFieldsNotSupported) {
        AssertFilter(
            // Note that R"ast()ast" is empty string!
            R"ast(
                (Coalesce
                    (==
                        (Member $row '"col_utf8")
                        (Member $row '"col_optional_utf8")
                    )
                    (Bool '"false")
                )
                )ast", R"pb(
                comparison {
                  operation: EQ
                  left_value { column: "col_utf8" }
                  right_value { column: "col_optional_utf8" }
                }
            )pb");
    }

    Y_UNIT_TEST(StringFieldsNotSupported2) {
        AssertFilter(
            // Note that R"ast()ast" is empty string!
            R"ast(
                (!=
                    (Member $row '"col_string")
                    (String '"value")
                )
                )ast", R"pb(
                comparison {
                  operation: NE
                  left_value { column: "col_string" }
                  right_value {
                    typed_value {
                      type { type_id: STRING }
                      value { bytes_value: "value" }
                    }
                  }
                }
            )pb");
    }

    Y_UNIT_TEST(RegexpPushdown) {
        AssertFilter(
            // Test REGEXP pushdown with a simple pattern matching digits
            R"ast(
                (Coalesce
                    (Apply (Udf '"Re2.Grep" '((String '"\\\\d+") (Nothing 
                        (OptionalType 
                            (StructType 
                                '('"CaseSensitive" (DataType 'Bool))
                                '('"DotNl" (DataType 'Bool)) 
                                '('"Literal" (DataType 'Bool)) 
                                '('"LogErrors" (DataType 'Bool)) 
                                '('"LongestMatch" (DataType 'Bool)) 
                                '('"MaxMem" (DataType 'Uint64)) 
                                '('"NeverCapture" (DataType 'Bool)) 
                                '('"NeverNl" (DataType 'Bool)) 
                                '('"OneLine" (DataType 'Bool)) 
                                '('"PerlClasses" (DataType 'Bool)) 
                                '('"PosixSyntax" (DataType 'Bool)) 
                                '('"Utf8" (DataType 'Bool)) 
                                '('"WordBoundary" (DataType 'Bool))
                            )
                        )
                    ))) 
                        (Member $row '"col_string")
                    )
                    (Bool '"false")
                )
                )ast", R"pb(
                regexp {
                  value { column: "col_string" }
                  pattern {
                    typed_value {
                      type { type_id: STRING }
                      value { bytes_value: "\\\\d+" }
                    }
                  }
                }
            )pb");
    }

    Y_UNIT_TEST(DecimalPushdownPrecision10Scale0) {
        AssertFilter(
            R"ast(
                (==
                    (Member $row '"col_decimal_precision10_scale0")
                    (Decimal '"1" '"10" '"0")
                )
                )ast", R"pb(
                comparison {
                  operation: EQ
                  left_value { column: "col_decimal_precision10_scale0" }
                  right_value {
                    typed_value {
                      type { decimal_type { precision: 10 scale: 0 } }
                      value { bytes_value: "\001\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000" }
                    }
                  }
                }
            )pb");
    }

    Y_UNIT_TEST(DecimalPushdownPrecesion4Scale2) {
        // Test with negative decimal value with fractional part
        AssertFilter(
            R"ast(
                (==
                    (Member $row '"col_decimal_precision4_scale2")
                    (Decimal '"-22.22" '"4" '"2")
                )
                )ast", R"pb(
                comparison {
                  operation: EQ
                  left_value { column: "col_decimal_precision4_scale2" }
                  right_value {
                    typed_value {
                      type { decimal_type { precision: 4 scale: 2 } }
                      value { bytes_value: "R\367\377\377\377\377\377\377\377\377\377\377\377\377\377\377" }
                    }
                  }
                }
            )pb");
    }

    Y_UNIT_TEST(FormatUuidPredicate) {
        const auto& filter = BuildProtoFilterFromLambda(R"ast((== (Member $row '"col_uuid") (Uuid '"0123456789abcdef")))ast");
        UNIT_ASSERT_STRINGS_EQUAL(FormatPredicate(filter), R"sql((`col_uuid` = Uuid("33323130-3534-3736-3839-616263646566")))sql");
    }

    Y_UNIT_TEST(EqualUuid) {
        // Literal "0123456789abcdef" is 16 bytes = low_128 LE + high_128 LE.
        AssertFilter(R"ast((== (Member $row '"col_uuid") (Uuid '"0123456789abcdef")))ast", R"pb(
            comparison {
              operation: EQ
              left_value { column: "col_uuid" }
              right_value {
                typed_value {
                  type { type_id: UUID }
                  value { low_128: 3978425819141910832 high_128: 7378413942531504440 }
                }
              }
            }
        )pb");
    }
}
