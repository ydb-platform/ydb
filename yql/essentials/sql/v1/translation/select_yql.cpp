#include "select_yql.h"

#include "context.h"
#include "source.h"

#include <util/generic/algorithm.h>
#include <util/generic/array_ref.h>
#include <util/generic/hash_set.h>
#include <util/generic/overloaded.h>
#include <util/generic/scope.h>
#include <util/stream/output.h>

namespace NSQLTranslationV1 {

class IYqlSource: public ISource {
public:
    explicit IYqlSource(TPosition position)
        : ISource(std::move(position))
    {
    }

    TAstNode* Translate(TContext& ctx) const override {
        return Node_->Translate(ctx);
    }

    TNodePtr Build(TContext& ctx) override {
        Y_UNUSED(ctx);
        return Node_;
    }

    TMaybe<bool> AddColumn(TContext& ctx, TColumnNode& column) final {
        Y_UNUSED(ctx, column);
        return true;
    }

    ISource* GetSource() final {
        return this;
    }

protected:
    TNodePtr Node_;
};

class TYqlFlattenNodeBase: public IYqlSource {
public:
    using IYqlSource::IYqlSource;

protected:
    TNodePtr BuildBlockLambda(TNodePtr body) const {
        return BuildLambda(Pos_, Y("row"), std::move(body), "res");
    }
};

class TYqlFlattenColumnsNode final: public TYqlFlattenNodeBase {
public:
    explicit TYqlFlattenColumnsNode(TPosition position)
        : TYqlFlattenNodeBase(std::move(position))
    {
    }

    bool DoInit(TContext& ctx, ISource* src) override {
        Y_UNUSED(ctx, src);
        Node_ = Q(Y(Q("flatten_columns"), Y("YqlFlattenColumns", BuildBlockLambda(BuildFlattenColumns("row")))));
        return true;
    }

    TNodePtr DoClone() const override {
        return new TYqlFlattenColumnsNode(*this);
    }
};

class TYqlFlattenByNode final: public TYqlFlattenNodeBase {
public:
    TYqlFlattenByNode(
        TPosition position,
        TString mode,
        TFlattenByArgs&& args)
        : TYqlFlattenNodeBase(std::move(position))
        , Mode_(std::move(mode))
        , Args_(std::move(args))
    {
    }

    bool DoInit(TContext& ctx, ISource* src) override {
        if (!InitFlattenBy(ctx, src)) {
            return false;
        }

        TNodePtr preFlatten = Y("Void");
        if (IsFlattenByExprs()) {
            preFlatten = BuildLambda(Pos_, Y("row"), BuildPreFlattenMap(ctx));
        }
        TNodePtr flatten = BuildBlockLambda(BuildFlattenByColumns("row"));
        Node_ = Q(Y(Q("flatten_by"), Y("YqlFlattenBy", std::move(preFlatten), std::move(flatten))));
        return true;
    }

    TNodePtr DoClone() const override {
        return new TYqlFlattenByNode(*this);
    }

private:
    bool InitFlattenBy(TContext& ctx, ISource* src) {
        TVector<TNodePtr> columns;
        TVector<TNodePtr> expressions;
        for (const auto& argument : Args_.Arguments) {
            columns.push_back(argument.Column);
            if (argument.Expression) {
                expressions.push_back(argument.Expression);
            }
        }

        if (!AddExpressions(ctx, columns, EExprSeat::FlattenBy) ||
            !AddExpressions(ctx, expressions, EExprSeat::FlattenByExpr)) {
            return false;
        }

        SetFlattenByMode(Mode_);
        if (!ISource::DoInit(ctx, src)) {
            return false;
        }
        const ISource& source = *this;
        return NSQLTranslationV1::Init(ctx, this, source.Expressions(EExprSeat::FlattenByExpr));
    }

    TString Mode_;
    TFlattenByArgs Args_;
};

class TYqlTableRefNode final: public INode, private TYqlTableRefArgs {
public:
    TYqlTableRefNode(TPosition position, TYqlTableRefArgs&& args)
        : INode(std::move(position))
        , TYqlTableRefArgs(std::move(args))
    {
    }

    bool DoInit(TContext& ctx, ISource* src) override {
        TNodePtr source = BuildDataSource();
        TNodePtr key = BuildKey(ctx);

        if (!key || !source->Init(ctx, src) || !key->Init(ctx, src)) {
            return false;
        }

        const TString ref = ctx.MakeName("yql_read");

        TNodePtr read = Y("Read!", "world", std::move(source), std::move(key), Y("Void"), Q(Y()));
        TBlocks& blocks = ctx.GetCurrentBlocks();
        blocks.emplace_back(Y("let", ref, std::move(read)));
        blocks.emplace_back(Y("let", "world", Y("Left!", ref)));
        Node_ = Y("Right!", ref);

        return true;
    }

    TAstNode* Translate(TContext& ctx) const override {
        return Node_->Translate(ctx);
    }

    TNodePtr DoClone() const override {
        return new TYqlTableRefNode(*this);
    }

private:
    TNodePtr BuildDataSource() const {
        TNodePtr service = BuildQuotedAtom(Pos_, Service);
        TNodePtr cluster = ToAtom(Cluster);
        return Y("DataSource", std::move(service), std::move(cluster));
    }

    TNodePtr BuildKey(TContext& ctx) const {
        if (IsAnonymous) {
            TNodePtr key = ToAtom(Key);
            return Y("TempTable", std::move(key));
        }

        auto cluster = ToDeferredAtom(Cluster, ctx);
        auto key = ToDeferredAtom(Key, ctx);
        if (!View.empty()) {
            TNodePtr tableKey = BuildTableKey(Pos_, Service, cluster, key, View);
            return tableKey->GetTableKeys()->BuildKeys(ctx, ITableKeys::EBuildKeysMode::INPUT);
        }

        TNodePtr prefixed = ctx.GetPrefixedPath(Service, cluster, key);
        YQL_ENSURE(prefixed);
        return Y("Key", Q(Y(Q("table"), Y("String", std::move(prefixed)))));
    }

    TDeferredAtom ToDeferredAtom(TDeferredAtom atom, TContext& ctx) const {
        if (atom.GetLiteral()) {
            return atom;
        }

        return TDeferredAtom(Y("EvaluateAtom", atom.Build()), ctx);
    }

    TNodePtr ToAtom(TDeferredAtom atom) const {
        if (atom.GetLiteral()) {
            return BuildQuotedAtom(Pos_, *atom.GetLiteral());
        }

        return Y("EvaluateAtom", atom.Build());
    }

    TNodePtr Node_;
};

class TYqlValuesNode final: public IYqlSource, private TYqlValuesArgs {
public:
    TYqlValuesNode(TPosition position, TYqlValuesArgs&& args)
        : IYqlSource(std::move(position))
        , TYqlValuesArgs(std::move(args))
    {
    }

    bool DoInit(TContext& ctx, ISource* src) override {
        for (const auto& row : Rows) {
            if (!::NSQLTranslationV1::Init(ctx, src, row)) {
                return false;
            }
        }

        if (TMaybe<size_t> width = Width(Rows, ctx)) {
            Width_ = *width;
        } else {
            return false;
        }

        Values_ = BuildValueList(Rows);
        return static_cast<bool>(Values_);
    }

    TAstNode* Translate(TContext& ctx) const override {
        return Build(ctx)->Translate(ctx);
    }

    TNodePtr Build(TContext& ctx) const {
        Y_UNUSED(ctx);
        return Y("YqlSelect",
                 Q(Y(Q(Y(Q("set_items"),
                         Q(Y(Y("YqlSetItem",
                               Q(Y(Q(Y(Q("values"),
                                       Q(BuildColumnList()),
                                       Values_))))))))),
                     Q(Y(Q("set_ops"), Q(Y(Q("push"))))))));
    }

    TNodePtr Build(TContext& ctx) final {
        return static_cast<const TYqlValuesNode*>(this)->Build(ctx);
    }

    TNodePtr DoClone() const override {
        return new TYqlValuesNode(*this);
    }

    bool SetColumns(TVector<TYqlColumnRef> columns, TContext& ctx) {
        if (columns.empty()) {
            return true;
        }

        if (Width_ < columns.size()) {
            ctx.Error() << "Derived column list size "
                        << "exceeds column count in VALUES";
            return false;
        }

        Columns_ = std::move(columns);
        return true;
    }

private:
    TNodePtr BuildColumnList() const {
        TNodePtr columns = Y();
        for (size_t i = 0; i < Width_; ++i) {
            TPosition position = Pos_;
            TString name;
            if (!Columns_ || Columns_->size() <= i) {
                name = TStringBuilder() << "column" << i;
            } else {
                const auto& c = Columns_->at(i);
                position = c.Position;
                name = c.Name;
            }

            columns->Add(BuildQuotedAtom(std::move(position), name));
        }
        return columns;
    }

    TNodePtr BuildValueList(const TVector<TVector<TNodePtr>>& rows) const {
        TNodePtr values = Y("YqlValuesList");
        for (const auto& row : rows) {
            TNodePtr value = Y();
            for (const TNodePtr& column : row) {
                value->Add(column);
            }

            values->Add(Q(std::move(value)));
        }
        return values;
    }

    TMaybe<size_t> Width(const TVector<TVector<TNodePtr>>& rows, TContext& ctx) const {
        size_t width = std::numeric_limits<size_t>::max();
        for (const auto& row : rows) {
            if (width == std::numeric_limits<size_t>::max()) {
                width = row.size();
            } else if (width != row.size()) {
                ctx.Error() << "VALUES lists must all be the same length. "
                            << "Expected width is " << width << ", "
                            << "but got " << row.size();
                return Nothing();
            }
        }
        return width;
    }

    TNodePtr Values_;
    size_t Width_ = 0;
    TMaybe<TVector<TYqlColumnRef>> Columns_;
};

class TYqlSelectLikeNode: public IYqlSource {
public:
    explicit TYqlSelectLikeNode(TPosition position)
        : IYqlSource(std::move(position))
    {
    }

protected:
    bool Init(TContext& ctx, ISource* src, const TMaybe<TOrderBy>& orderBy) const {
        if (!orderBy) {
            return true;
        }

        for (const auto& key : orderBy->Keys) {
            if (!key->OrderExpr->Init(ctx, src)) {
                return false;
            }
        }

        return true;
    }

    TNodePtr BuildSortSpecification(const TVector<TSortSpecificationPtr>& keys) const {
        TNodePtr specification = Y();
        for (const TSortSpecificationPtr& key : keys) {
            specification->Add(BuildSortSpecification(key));
        }
        return specification;
    }

    TNodePtr BuildSortSpecification(const TSortSpecificationPtr& key) const {
        TString modifier = key->Ascending ? "asc" : "desc";
        return Y("YqlSort", Y("Void"), Y("lambda", Q(Y()), key->OrderExpr), Q(modifier), Q("first"));
    }
};

class TYqlSetItemNode final: public TYqlSelectLikeNode, private TYqlSetItemArgs {
public:
    explicit TYqlSetItemNode(TYqlSetItemArgs&& args)
        : TYqlSelectLikeNode(args.Position)
        , TYqlSetItemArgs(std::move(args))
    {
    }

    bool DoInit(TContext& ctx, ISource* src) override {
        if (!InitProjection(ctx, src) ||
            !InitWithout(ctx) ||
            !InitSource(ctx, src) ||
            (Where && !Where->GetRef().Init(ctx, src)) ||
            (GroupBy && !Init(ctx, src, *GroupBy)) ||
            (Having && !Having->GetRef().Init(ctx, src)) ||
            !Init(ctx, src, Windows) ||
            !TYqlSelectLikeNode::Init(ctx, src, OrderBy) ||
            (Limit && !Limit->GetRef().Init(ctx, src)) ||
            (Offset && !Offset->GetRef().Init(ctx, src)))
        {
            return false;
        }

        TNodePtr item = Y();
        item->Add(Q(Y(Q("result"), Q(BuildYqlResultItems(ctx)))));

        if (Without) {
            TNodePtr setting = Y(Q("without"), Q(BuildWithoutColumns(Without->Columns)));
            if (Without->IsIfExists) {
                setting->Add(Q("if_exists"));
            }
            item->Add(Q(std::move(setting)));
        }

        if (Distinct) {
            item->Add(Q(Y(Q("distinct_all"))));
        }

        if (Source) {
            YQL_ENSURE(
                !Source->Sources.empty(),
                "Expected non-empty sources, got " << Source->Sources.size());
            YQL_ENSURE(
                Source->Sources.size() == Source->Constraints.size() + 1,
                "Expected len(join_sources) == len(join_constraints) + 1, got "
                    << Source->Sources.size() << " != " << Source->Constraints.size());

            TNodePtr from = Y();
            for (const TYqlSource& source : Source->Sources) {
                if (auto element = BuildFromElement(ctx, source)) {
                    from->Add(std::move(*element));
                } else {
                    return false;
                }
            }

            TNodePtr joinOps = Y();
            joinOps->Add(Q(Y(Q("push"))));
            for (const auto& constraint : Source->Constraints) {
                joinOps->Add(Q(Y(Q("push"))));
                joinOps->Add(BuildJoinConstraint(constraint));
            }

            item->Add(Q(Y(Q("from"), Q(std::move(from)))));
            item->Add(Q(Y(Q("join_ops"), Q(Y(Q(std::move(joinOps)))))));
        }

        if (Where) {
            if (!Source) {
                ctx.Error() << "Filtering is not allowed without FROM";
                return false;
            }

            item->Add(Q(Y(Q("where"), BuildYqlWhere(*Where))));
        }

        if (GroupBy) {
            item->Add(Q(Y(Q("group_by"), Q(BuildGroupBy(*GroupBy)))));
            if (Where && !ctx.GroupByExprAfterWhere) {
                item->Add(Q(Y(Q("group_by_expr_before_where"))));
            }
            if (GroupBy->IsCompact) {
                item->Add(Q(Y(Q("group_by_compact"))));
            }
        }

        if (Having) {
            item->Add(Q(Y(Q("having"), BuildYqlWhere(*Having))));
        }

        if (!Windows.empty()) {
            item->Add(Q(Y(Q("window"), BuildWindows(Windows))));
        }

        if (OrderBy) {
            item->Add(Q(Y(Q("sort"), Q(BuildSortSpecification(OrderBy->Keys)))));
        }

        if (Limit) {
            item->Add(Q(Y(Q("limit"), *Limit)));
        }

        if (Offset) {
            item->Add(Q(Y(Q("offset"), *Offset)));
        }

        Node_ = Y("YqlSetItem", Q(std::move(item)));

        return true;
    }

    TNodePtr DoClone() const override {
        return new TYqlSetItemNode(*this);
    }

    TMaybe<TOrderBy> ExtractOrderBy() {
        return std::exchange(OrderBy, Nothing());
    }

    bool IsOrdered() const {
        return OrderBy.Defined();
    }

    TMaybe<TNodePtr> ExtractLimit() {
        return std::exchange(Limit, Nothing());
    }

    TMaybe<TNodePtr> ExtractOffset() {
        return std::exchange(Offset, Nothing());
    }

private:
    bool InitWithout(TContext& ctx) const {
        if (!Without || !IsJoin()) {
            return true;
        }
        bool valid = true;
        for (const auto& column : Without->Columns) {
            if (column.Source.empty()) {
                ctx.Error(column.Position) << "Expected correlation name for WITHOUT in JOIN";
                valid = false;
            }
        }
        return valid;
    }

    TNodePtr BuildWithoutColumns(const TVector<TYqlWithout::TColumn>& withoutColumns) const {
        TNodePtr columns = Y();
        for (const auto& column : withoutColumns) {
            columns->Add(Q(Y(
                BuildQuotedAtom(column.Position, column.Source),
                BuildQuotedAtom(column.Position, column.Name))));
        }
        return columns;
    }

    bool InitProjection(TContext& ctx, ISource* src) const {
        YQL_ENSURE(!Projection.empty());
        for (const auto& term : Projection) {
            if (!term->IsAsterisk() && term->GetLabel().empty()) {
                if (auto alias = ColumnAlias(term)) {
                    term->SetLabel(*alias);
                }
            }
        }
        return NSQLTranslationV1::Init(ctx, src, Projection);
    }

    bool InitSource(TContext& ctx, ISource* src) const {
        if (!Source) {
            return true;
        }

        for (const auto& source : Source->Sources) {
            if (!source.Node->Init(ctx, src)) {
                return false;
            }

            if (source.Flatten && !source.Flatten->Init(ctx, src)) {
                return false;
            }
        }

        for (const auto& constraint : Source->Constraints) {
            if (!std::visit(TOverloaded{
                                [](std::monostate) { return true; },
                                [&](const TNonNull<TNodePtr>& condition) { return condition->Init(ctx, src); },
                                [&](const TYqlJoinConstraint::TUsingColumns& columns) {
                                    return NSQLTranslationV1::Init(ctx, src, columns, &TDeferredAtom::Build);
                                },
                            }, constraint.Condition)) {
                return false;
            }
        }

        return true;
    }

    bool Init(TContext& ctx, ISource* src, const TMap<TString, TWindow>& windows) {
        for (const auto& [_, window] : windows) {
            if (!Init(ctx, src, window)) {
                return false;
            }
        }

        return true;
    }

    bool Init(TContext& ctx, ISource* src, const TWindow& window) {
        return NSQLTranslationV1::Init(ctx, src, window.PartitionBy) &&
               TYqlSelectLikeNode::Init(ctx, src, window.OrderBy) &&
               Init(ctx, src, window.Frame->FrameBegin) &&
               Init(ctx, src, window.Frame->FrameEnd);
    }

    bool Init(TContext& ctx, ISource* src, const TFrameBoundPtr& bound) {
        return !bound->Bound || bound->Bound->Init(ctx, src);
    }

    bool Init(TContext& ctx, ISource* src, const TGroupBy& groupBy) const {
        const auto init = TOverloaded{
            [&](const TNodePtr& x) {
                return x->Init(ctx, src);
            },
            [&](const TGroupingSets& x) {
                return Init(ctx, src, x);
            },
            [&](const TGroupingSets::TRollup& x) {
                return NSQLTranslationV1::Init(ctx, src, x.Expressions);
            },
            [&](const TGroupingSets::TCube& x) {
                return NSQLTranslationV1::Init(ctx, src, x.Expressions);
            },
        };

        for (const TGroupBy::TElement& element : groupBy.Elements) {
            if (!std::visit(init, element)) {
                return false;
            }
        }

        return true;
    }

    bool Init(TContext& ctx, ISource* src, const TGroupingSets& groupingSet) const {
        for (const TVector<TNodePtr>& set : groupingSet.Sets) {
            if (!NSQLTranslationV1::Init(ctx, src, set)) {
                return false;
            }
        }

        return true;
    }

    TNodePtr BuildYqlResultItems(TContext& ctx) const {
        TNodePtr items = Y();
        for (const auto& term : Projection) {
            items->Add(BuildYqlResultItem(term, ctx));
        }
        return items;
    }

    TNodePtr BuildYqlResultItem(TNodePtr term, TContext& ctx) const {
        const TString& name = term->GetLabel();
        const bool isSynthetic = name.empty() && !term->IsAsterisk();
        const bool isImplicitlyLabeled = term->IsImplicitLabel();

        TNodePtr nameAtom = BuildQuotedAtom(Pos_, name);

        TNodePtr item = Y("YqlResultItem");
        item = L(std::move(item), std::move(nameAtom));
        item = L(std::move(item), Y("Void"));
        if (isSynthetic) {
            item = L(std::move(item), Q(Y(Q(Y(Q("synthetic"))))));
        }
        if (isImplicitlyLabeled && ctx.WarnOnAnsiAliasShadowing) {
            item = L(std::move(item), Q(Y(Q(Y(Q("warnShadow"))))));
        }
        item = L(std::move(item), Y("lambda", Q(Y()), std::move(term)));
        return item;
    }

    TMaybe<TString> ColumnAlias(const TNodePtr& term) const {
        if (!term->GetColumnName()) {
            return Nothing();
        }

        TString name = *term->GetColumnName();

        if (const auto* source = term->GetSourceName();
            source && !source->empty() && IsJoin()) {
            name.prepend(".").prepend(*source);
        }

        return name;
    }

    TMaybe<TNodePtr> BuildFromElement(TContext& ctx, TYqlSource source) const {
        const auto build = [this, &ctx, &source](
                               TNodePtr node,
                               TString name,
                               const TVector<TYqlColumnRef>& columns,
                               TYqlSourceAlias::EKind kind = TYqlSourceAlias::EKind::Subquery)
        {
            if (auto x = MoveOutIfSource(node)) {
                node = x->Build(ctx);
            }

            YQL_ENSURE(!name.empty(), "An empty source name is unsupported");

            TNodePtr nameAtom = BuildQuotedAtom(Pos_, name);

            TNodePtr columnList = Y();
            for (const TYqlColumnRef& c : columns) {
                columnList = L(std::move(columnList), BuildQuotedAtom(c.Position, c.Name));
            }

            TNodePtr x = Y();
            x = L(std::move(x), std::move(node));
            x = L(std::move(x), std::move(nameAtom));
            x = L(std::move(x), Q(std::move(columnList)));

            TNodePtr settings = Y();
            switch (kind) {
                case TYqlSourceAlias::EKind::Subquery:
                    break;
                case TYqlSourceAlias::EKind::CTE:
                    settings->Add(Q(Y(Q("cte"))));
                    break;
                case TYqlSourceAlias::EKind::IntoValues:
                    settings->Add(Q(Y(Q("into_values"))));
                    break;
            }
            if (source.Flatten) {
                settings->Add(source.Flatten);
            }
            if (source.Flatten || kind != TYqlSourceAlias::EKind::Subquery) {
                x = L(std::move(x), Q(std::move(settings)));
            }

            return Q(std::move(x));
        };

        if (ISource* x = source.Node->GetSource()) {
            TTableList tableList;
            x->GetInputTables(tableList);

            TNodePtr block = BuildInputTables(
                x->GetPos(),
                tableList,
                /*inSubquery=*/false,
                ctx.Scoped,
                /*emitToCurrentBlock=*/true);

            if (!block->Init(ctx, /*src=*/nullptr)) {
                return Nothing();
            }
        }

        if (!source.Alias) {
            return build(source.Node, ctx.MakeName("_yql_source_"), /*columns=*/{});
        }

        const auto kind = source.Alias->Kind;
        const auto& columns = source.Alias->Columns;

        if (auto* values = dynamic_cast<TYqlValuesNode*>(source.Node.Get())) {
            if (kind == TYqlSourceAlias::EKind::IntoValues && columns.empty()) {
                ctx.Error(source.Alias->Position)
                    << "INTO VALUES requires specification of table columns";
                return Nothing();
            }

            if (!values->SetColumns(columns, ctx)) {
                return Nothing();
            }

            return build(source.Node, source.Alias->Name, /*columns=*/{});
        }

        if (auto& columns = source.Alias->Columns) {
            switch (kind) {
                case TYqlSourceAlias::EKind::Subquery:
                    ctx.Error() << "Qualified by column names source alias "
                                << "is viable only for VALUES statement at subquery";
                    return Nothing();
                case TYqlSourceAlias::EKind::CTE:
                case TYqlSourceAlias::EKind::IntoValues:
                    return build(source.Node, source.Alias->Name, columns, kind);
            }
        }

        return build(source.Node, source.Alias->Name, /*columns=*/{});
    }

    TNodePtr BuildJoinConstraint(const TYqlJoinConstraint::TUsingColumns& constraint) const {
        auto columns = Y();
        for (const auto& column : constraint) {
            columns->Add(column.GetLiteral() ? column.Build() : Y("EvaluateAtom", column.Build()));
        }
        return Q(std::move(columns));
    }

    TNodePtr BuildJoinConstraint(const TYqlJoinConstraint& constraint) const {
        if (const auto* usingColumns = std::get_if<TYqlJoinConstraint::TUsingColumns>(&constraint.Condition)) {
            return Q(Y(Q(ToString(constraint.Kind)), Q("using"), BuildJoinConstraint(*usingColumns)));
        }

        // YQL has no IMPLICIT CROSS JOIN (COMMA) over JOIN precedence.
        // Consider the following query:
        // FROM       (VALUES (01)      ) AS a(a)
        // CROSS JOIN (VALUES (10)      ) AS b(b) -- 'CROSS JOIN' <-> ','
        // RIGHT JOIN (VALUES (10), (00)) AS c(c) ON b.b = c.c;

        EYqlJoinKind kind = constraint.Kind;
        if (constraint.Kind == EYqlJoinKind::Cross) {
            kind = EYqlJoinKind::Inner;
        }

        TNodePtr condition;
        if (constraint.Kind == EYqlJoinKind::Cross) {
            YQL_ENSURE(std::holds_alternative<std::monostate>(constraint.Condition));
            condition = Y("Bool", Q("true"));
        } else {
            condition = std::get<TNonNull<TNodePtr>>(constraint.Condition);
        }

        return Q(Y(
            Q(ToString(kind)),
            Y("YqlWhere", Y("Void"), Y("lambda", Q(Y()), std::move(condition)))));
    }

    TNodePtr BuildGroupBy(const TGroupBy& groupBy) const {
        TNodePtr clause = Y();
        for (const TGroupBy::TElement& element : groupBy.Elements) {
            clause = L(std::move(clause), BuildGroupByElement(element));
        }
        return clause;
    }

    TNodePtr BuildGroupByElement(const TGroupBy::TElement& element) const {
        return std::visit(
            TOverloaded{
                [&](const TNodePtr& key) {
                    TNodePtr alias;
                    if (const TString& label = key->GetLabel(); !label.empty()) {
                        TPosition pos = key->GetLabelPos().GetOrElse(key->GetPos());
                        alias = BuildQuotedAtom(std::move(pos), label);
                    }

                    return BuildYqlGroup(key, std::move(alias));
                },
                [&](const TGroupingSets::TRollup& rollup) {
                    return BuildGroupingSet("rollup", {&rollup.Expressions, 1});
                },
                [&](const TGroupingSets::TCube& cube) {
                    return BuildGroupingSet("cube", {&cube.Expressions, 1});
                },
                [&](const TGroupingSets& groupingSets) {
                    return BuildGroupingSet("sets", groupingSets.Sets);
                },
            },
            element);
    }

    TNodePtr BuildGroupingSet(const TString& kind, TArrayRef<const TVector<TNodePtr>> sets) const {
        const bool hasAlias = AnyOf(sets, [](const auto& set) {
            return AnyOf(set, [](const TNodePtr& key) { return !key->GetLabel().empty(); });
        });

        TNodePtr node = Y("YqlGroupingSet", Q(kind));
        TNodePtr aliases = hasAlias ? Y(Q(kind)) : nullptr;
        for (const auto& set : sets) {
            TNodePtr keys = Y();
            TNodePtr names = hasAlias ? Y() : nullptr;
            for (const TNodePtr& key : set) {
                keys = L(std::move(keys), key);
                if (hasAlias) {
                    TPosition pos = key->GetLabelPos().GetOrElse(key->GetPos());
                    names = L(std::move(names), BuildQuotedAtom(std::move(pos), key->GetLabel()));
                }
            }

            node = L(std::move(node), Q(std::move(keys)));
            if (hasAlias) {
                aliases = L(std::move(aliases), Q(std::move(names)));
            }
        }

        return BuildYqlGroup(std::move(node), hasAlias ? Q(std::move(aliases)) : nullptr);
    }

    TNodePtr BuildYqlGroup(TNodePtr node, TNodePtr aliases = {}) const {
        TNodePtr group = Y("YqlGroup", Y("Void"), Y("lambda", Q(Y()), std::move(node)));
        if (aliases) {
            group = L(std::move(group), std::move(aliases));
        }

        return group;
    }

    TNodePtr BuildWindows(const TMap<TString, TWindow>& windows) const {
        TNodePtr xs = Y();
        for (const auto& [name, w] : windows) {
            xs = L(std::move(xs), BuildYqlWindow(name, w));
        }
        return Q(xs);
    }

    TNodePtr BuildYqlWindow(TString name, const TWindow& window) const {
        return Y("YqlWindow", Q(std::move(name)), Q(""),
                 Q(BuildYqlWindowGroups(window.PartitionBy)),
                 Q(BuildSortSpecification(window.OrderBy.GetOrElse({}).Keys)),
                 Q(BuildYqlWindowFrame(window.Frame)));
    }

    TNodePtr BuildYqlWindowGroups(const TVector<TNodePtr>& partitionBy) const {
        TNodePtr xs = Y();
        for (TNodePtr key : partitionBy) {
            xs = L(std::move(xs), BuildYqlGroup(std::move(key)));
        }
        return xs;
    }

    TNodePtr BuildYqlWindowFrame(const TFrameSpecificationPtr& frame) const {
        TNodePtr xs = Y();

        xs = L(std::move(xs), Q(Y(Q("type"), Q(ToString(frame->FrameType)))));

        xs = WithFrameBound(std::move(xs), "from", frame->FrameBegin);
        xs = WithFrameBound(std::move(xs), "to", frame->FrameEnd);

        if (auto x = ToString(frame->FrameExclusion)) {
            xs = L(std::move(xs), Q(Y(Q("exclude"), Q(std::move(*x)))));
        }

        return xs;
    }

    TNodePtr WithFrameBound(TNodePtr xs, const TString& side, const TFrameBoundPtr& bound) const {
        const bool isBound = static_cast<bool>(bound->Bound);

        if (auto x = ToString(bound->Settings)) {
            const bool isPrefixed = (isBound || bound->Settings == EFrameSettings::FrameCurrentRow);
            TStringBuf prefix = isPrefixed ? "" : "u";
            xs = L(std::move(xs), Q(Y(Q(side), Q(prefix + *x))));
        }

        if (isBound) {
            xs = L(std::move(xs), Q(Y(Q(side + "_value"), Y("EvaluateExpr", bound->Bound))));
        }

        return xs;
    }

    TNodePtr BuildYqlWhere(TNodePtr expr) const {
        return Y("YqlWhere", Y("Void"), Y("lambda", Q(Y()), std::move(expr)));
    }

    static TString ToString(EYqlJoinKind kind) {
        switch (kind) {
            case EYqlJoinKind::Cross:
                return "cross";
            case EYqlJoinKind::Inner:
                return "inner";
            case EYqlJoinKind::Full:
                return "full";
            case EYqlJoinKind::Left:
                return "left";
            case EYqlJoinKind::Right:
                return "right";
        }
    }

    static TString ToString(EFrameType kind) {
        switch (kind) {
            case FrameByRows:
                return "rows";
            case FrameByRange:
                return "range";
            case FrameByGroups:
                return "groups";
        }
    }

    static TMaybe<TString> ToString(EFrameExclusions kind) {
        switch (kind) {
            case FrameExclNone:
                return Nothing();
            case FrameExclCurRow:
                return "c";
            case FrameExclGroup:
                return "cp";
            case FrameExclTies:
                return "p";
        }
    }

    static TMaybe<TString> ToString(EFrameSettings kind) {
        switch (kind) {
            case FrameUndefined:
                return Nothing();
            case FramePreceding:
                return "p";
            case FrameCurrentRow:
                return "c";
            case FrameFollowing:
                return "f";
        }
    }

    bool IsJoin() const {
        return Source && 1 < Source->Sources.size();
    }
};

class TYqlSelectNode final: public TYqlSelectLikeNode, private TYqlSelectArgs {
public:
    TYqlSelectNode(TPosition position, TYqlSelectArgs&& args)
        : TYqlSelectLikeNode(std::move(position))
        , TYqlSelectArgs(std::move(args))
        , SetItems_(Reserve(SetItems.size()))
    {
        for (const TYqlSetItemArgs& args : SetItems) {
            SetItems_.emplace_back(new TYqlSetItemNode(TYqlSetItemArgs(args)));
        }
    }

    bool DoInit(TContext& ctx, ISource* src) override {
        if (!NSQLTranslationV1::Init(ctx, src, SetItems_) ||
            !Init(ctx, src, OrderBy) ||
            (Limit && !Limit->GetRef().Init(ctx, src)) ||
            (Offset && !Offset->GetRef().Init(ctx, src))) {
            return false;
        }

        TNodePtr setItems = Y();
        for (TNodePtr setItem : SetItems_) {
            setItems->Add(std::move(setItem));
        }

        TNodePtr setOps = Y();
        for (EYqlSetOp op : SetOps) {
            setOps->Add(Q(ToString(op)));
        }

        TNodePtr body = Y();
        body->Add(Q(Y(Q("set_items"), Q(std::move(setItems)))));
        body->Add(Q(Y(Q("set_ops"), Q(std::move(setOps)))));

        if (OrderBy) {
            body->Add(Q(Y(Q("sort"), Q(BuildSortSpecification(OrderBy->Keys)))));
        }

        if (Limit) {
            body->Add(Q(Y(Q("limit"), *Limit)));
        }

        if (Offset) {
            body->Add(Q(Y(Q("offset"), *Offset)));
        }

        Node_ = Y("YqlSelect", Q(std::move(body)));
        return true;
    }

    TNodePtr DoClone() const override {
        return new TYqlSelectNode(*this);
    }

    EOrderKind GetOrderKind() const override {
        return IsOrdered() ? EOrderKind::Sort : EOrderKind::None;
    }

    TMaybe<TOrderBy> ExtractOrderBy() {
        YQL_ENSURE(!SetItems.empty());
        if (1 < SetItems.size()) {
            return std::exchange(OrderBy, Nothing());
        }
        return GetSingleSetItem().ExtractOrderBy();
    }

    bool IsOrdered() const {
        YQL_ENSURE(!SetItems.empty());
        if (1 < SetItems.size()) {
            return OrderBy.Defined();
        }
        return GetSingleSetItem().IsOrdered();
    }

    TMaybe<TNodePtr> ExtractLimit() {
        YQL_ENSURE(!SetItems.empty());
        if (1 < SetItems.size()) {
            return std::exchange(Limit, Nothing());
        }
        return GetSingleSetItem().ExtractLimit();
    }

    TMaybe<TNodePtr> ExtractOffset() {
        YQL_ENSURE(!SetItems.empty());
        if (1 < SetItems.size()) {
            return std::exchange(Offset, Nothing());
        }
        return GetSingleSetItem().ExtractOffset();
    }

    bool HasStarInProjection() const {
        for (const auto& arm : SetItems) {
            for (const auto& term : arm.Projection) {
                if (term->IsAsterisk()) {
                    return true;
                }
            }
        }
        return false;
    }

    const TYqlSelectArgs& Args() const {
        return *this;
    }

private:
    const TYqlSetItemNode& GetSingleSetItem() const {
        YQL_ENSURE(SetItems_.size() == 1);
        const INode* item = SetItems_.at(0).Get();
        const auto* node = dynamic_cast<const TYqlSetItemNode*>(item);
        YQL_ENSURE(node);
        return *node;
    }

    TYqlSetItemNode& GetSingleSetItem() {
        YQL_ENSURE(SetItems_.size() == 1);
        INode* item = SetItems_.at(0).Get();
        auto* node = dynamic_cast<TYqlSetItemNode*>(item);
        YQL_ENSURE(node);
        return *node;
    }

    TVector<TNodePtr> SetItems_;
};

bool IsYqlSource(const TNodePtr& node) {
    return IsYqlSubqueryRef(node) ||
           dynamic_cast<TYqlSelectNode*>(node.Get()) ||
           dynamic_cast<TYqlValuesNode*>(node.Get());
}

class TYqlStatementNode final: public INode {
public:
    explicit TYqlStatementNode(TNodePtr source)
        : INode(source->GetPos())
        , Source_(std::move(source))
    {
    }

    bool DoInit(TContext& ctx, ISource* src) override {
        TBlocks dependencies;
        {
            ctx.PushCurrentBlocks(&dependencies);
            Y_DEFER {
                ctx.PopCurrentBlocks();
            };

            if (!Source_->Init(ctx, src)) {
                return false;
            }
        }

        TNodePtr block = BuildList(GetPos(), std::move(dependencies));
        {
            block->Add(Y("let", "output", Source_));

            TNodePtr options = Y();
            options->Add(Q(Y(Q("type"))));
            options->Add(Q(Y(Q("autoref"))));

            const bool ordered = IsOrdered();
            if (!ordered) {
                options->Add(Q(Y(Q("unordered"))));
            }

            TNodePtr settings = Q(std::move(options));

            if (const auto* select = dynamic_cast<const TYqlSelectNode*>(Source_.Get())) {
                TNodePtr writeOptions = Y("YqlSelectWriteOptions", "output", std::move(settings));
                if (select->HasStarInProjection()) {
                    writeOptions->Add(Q("has_star"));
                }

                block->Add(Y("let", "result_options", std::move(writeOptions)));
                settings = BuildAtom(GetPos(), "result_options", NYql::TAstNodeFlags::Default);
            }

            if (!ordered) {
                block->Add(Y("let", "output", Y("Unordered", "output")));
            }
            block->Add(Y("let", "result_sink", Y("DataSink", Q("result"))));
            block->Add(Y("let", "world",
                         Y("Write!", "world", "result_sink", Y("Key"), "output", std::move(settings))));

            block->Add(Y("return", Y("Commit!", "world", "result_sink")));
        }

        Node_ = Y("block", Q(std::move(block)));

        return true;
    }

    TAstNode* Translate(TContext& ctx) const override {
        return Node_->Translate(ctx);
    }

    TNodePtr DoClone() const override {
        return new TYqlStatementNode(*this);
    }

private:
    bool IsOrdered() const {
        if (const auto* select = dynamic_cast<const TYqlSelectNode*>(Source_.Get())) {
            return select->IsOrdered();
        }

        return false;
    }

    TNodePtr Source_;
    TNodePtr Node_;
};

class TYqlSubLinkNode final: public INode {
public:
    struct TScalar {
    };

    struct TExists {
    };

    struct TIn {
        TNodePtr Expression;
    };

    using TVariant = std::variant<
        TScalar,
        TExists,
        TIn>;

    TYqlSubLinkNode(TNodePtr source, TVariant variant)
        : INode(source->GetPos())
        , Source_(Unbox(std::move(source)))
        , Variant_(std::move(variant))
    {
        YQL_ENSURE(IsYqlSource(Source_));
    }

    TString GetOpName() const override {
        return "YqlSubLink";
    }

    bool DoInit(TContext& ctx, ISource* src) override {
        if (!Source_->Init(ctx, src) ||
            !Init(ctx, src, Variant_)) {
            return false;
        }

        Node_ = BuildSubLink(Source_, Variant_, ctx);
        return true;
    }

    TAstNode* Translate(TContext& ctx) const override {
        return Node_->Translate(ctx);
    }

    TNodePtr DoClone() const override {
        return new TYqlSubLinkNode(*this);
    }

    TNodePtr Source() const {
        YQL_ENSURE(
            std::holds_alternative<TScalar>(Variant_),
            "Only a scalar subquery can be a box for a select");
        return Source_;
    }

private:
    bool Init(TContext& ctx, ISource* src, const TVariant& variant) {
        return std::visit(
            TOverloaded{
                [&](const TScalar&) { return true; },
                [&](const TExists&) { return true; },
                [&](const TIn& x) { return Init(ctx, src, x); },
            }, variant);
    }

    bool Init(TContext& ctx, ISource* src, const TIn& in) {
        return in.Expression->Init(ctx, src);
    }

    TNodePtr BuildSubLink(TNodePtr source, const TVariant& variant, TContext& ctx) {
        source = Y("lambda", Q(Y()), std::move(source));
        return std::visit(
            TOverloaded{
                [&](const TScalar& x) { return ToSubLink(std::move(source), x); },
                [&](const TExists& x) { return ToSubLink(std::move(source), x); },
                [&](const TIn& x) { return ToSubLink(std::move(source), x, ctx); },
            }, variant);
    }

    TNodePtr ToSubLink(TNodePtr lambda, const TScalar&) {
        return Y("YqlSubLink", Q("expr"), Y("Void"), Y("Void"), Y("Void"), std::move(lambda));
    }

    TNodePtr ToSubLink(TNodePtr lambda, const TExists&) {
        return Y("YqlSubLink", Q("exists"), Y("Void"), Y("Void"), Y("Void"), std::move(lambda));
    }

    TNodePtr ToSubLink(TNodePtr lambda, const TIn& in, const TContext& ctx) {
        TNodePtr compare = Y("lambda", Q(Y("value")), Y("==", in.Expression, "value"));
        TNodePtr link = Y("YqlSubLink", Q("any"), Y("Void"), Y("Void"), std::move(compare), std::move(lambda));
        if (!ctx.AnsiInForEmptyOrNullableItemsCollections.Defined()) {
            link = L(std::move(link), Q(Y(Q(Y(Q("warnNoAnsiIn"))))));
        } else if (*ctx.AnsiInForEmptyOrNullableItemsCollections) {
            link = L(std::move(link), Q(Y(Q(Y(Q("ansiIn"))))));
        }
        return link;
    }

    static TNodePtr Unbox(TNodePtr node) {
        if (const auto* sub = dynamic_cast<const TYqlSubLinkNode*>(node.Get())) {
            node = sub->Source();
        }
        return node;
    }

    TNodePtr Source_;
    TVariant Variant_;
    TNodePtr Node_;
};

class TYqlStarNode final: public TAstListNode {
public:
    TYqlStarNode(TPosition position, TMaybe<TString> source)
        : TAstListNode(std::move(position))
        , Source_(std::move(source))
    {
        Add(Source_ ? "YqlQualifiedStar" : "YqlStar");
        if (Source_) {
            Add(BuildQuotedAtom(Pos_, *Source_));
        }
    }

    bool IsAsterisk() const override {
        return true;
    }

    const TString* GetSourceName() const override {
        return Source_ ? &*Source_ : nullptr;
    }

    TNodePtr DoClone() const override {
        return new TYqlStarNode(Pos_, Source_);
    }

private:
    TMaybe<TString> Source_;
};

EYqlSetOp AllQualified(EYqlSetOp op) {
    switch (op) {
        case EYqlSetOp::Push:
        case EYqlSetOp::UnionAll:
        case EYqlSetOp::ExceptAll:
        case EYqlSetOp::IntersectAll:
            YQL_ENSURE(false, "Unreachable");
        case EYqlSetOp::Union:
            return EYqlSetOp::UnionAll;
        case EYqlSetOp::Except:
            return EYqlSetOp::ExceptAll;
        case EYqlSetOp::Intersect:
            return EYqlSetOp::IntersectAll;
    }
}

TNodePtr GetYqlSource(const TNodePtr& node) {
    if (IsYqlSource(node)) {
        return node;
    }

    if (auto* link = dynamic_cast<TYqlSubLinkNode*>(node.Get())) {
        return link->Source();
    }

    return nullptr;
}

TSourcePtr ToTableExpression(TYqlSource source) {
    TPosition position = source.Node->GetPos();

    TMaybe<TOrderBy> orderBy;
    TMaybe<TNodePtr> limit;
    TMaybe<TNodePtr> offset;
    if (auto* select = dynamic_cast<TYqlSelectNode*>(source.Node.Get())) {
        orderBy = select->ExtractOrderBy();
        limit = select->ExtractLimit();
        offset = select->ExtractOffset();
    }

    TYqlSelectArgs select = {
        .SetItems = {{
            .Position = position,
            .Projection = {BuildYqlStar(position)},
            .Source = TYqlJoin{
                .Sources = {std::move(source)},
            },
            .OrderBy = std::move(orderBy),
        }},
        .SetOps = {EYqlSetOp::Push},
        .Limit = std::move(limit),
        .Offset = std::move(offset),
    };

    return BuildYqlSelect(std::move(position), std::move(select));
}

TNodePtr ToTableExpression(TNodePtr source) {
    return ToTableExpression(TYqlSource{.Node = std::move(source)});
}

bool HasUnprojectedOrderByColumn(const TNodePtr& source) {
    const auto* select = dynamic_cast<const TYqlSelectNode*>(source.Get());
    if (!select || select->Args().SetItems.size() != 1 || select->Args().Limit || select->Args().Offset) {
        return false;
    }

    const auto& item = select->Args().SetItems.front();
    if (!item.OrderBy) {
        return false;
    }

    THashSet<TString> projected;
    for (const auto& term : item.Projection) {
        if (term->IsAsterisk()) {
            return false;
        }
        if (term->GetLabel()) {
            projected.insert(term->GetLabel());
        } else if (const auto* column = term->GetColumnName()) {
            projected.insert(*column);
            if (const auto* source = term->GetSourceName(); source && *source) {
                projected.insert(DotJoin(*source, *column));
            }
        } else {
            return false;
        }
    }

    return AnyOf(item.OrderBy->Keys, [&](const auto& key) {
        const auto* column = key->OrderExpr->GetColumnName();
        if (!column) {
            return false;
        }
        // ToTableExpression replaces the original source alias.
        if (const auto* qualifier = key->OrderExpr->GetSourceName(); qualifier && *qualifier) {
            return true;
        }
        return !projected.contains(*column) && !key->OrderExpr->CanBeType();
    });
}

TYqlSelectArgs DestructYqlSelect(TNodePtr node) {
    const auto* select = dynamic_cast<const TYqlSelectNode*>(node.Get());
    YQL_ENSURE(select);

    return select->Args();
}

TNodePtr BuildYqlTableRef(TPosition position, TYqlTableRefArgs&& args) {
    return new TYqlTableRefNode(std::move(position), std::move(args));
}

TNodePtr BuildYqlSelf(TPosition position) {
    TNodePtr x = new TAstListNodeImpl(std::move(position));
    x->Add("YqlSelf");
    return x;
}

TNodePtr BuildYqlStar(TPosition position, TMaybe<TString> source) {
    return new TYqlStarNode(std::move(position), std::move(source));
}

TNodePtr BuildYqlFlattenColumns(TPosition position) {
    return new TYqlFlattenColumnsNode(std::move(position));
}

TNodePtr BuildYqlFlattenBy(
    TPosition position,
    TString mode,
    TFlattenByArgs&& args)
{
    return new TYqlFlattenByNode(
        std::move(position),
        std::move(mode),
        std::move(args));
}

TSourcePtr BuildYqlValues(TPosition position, TYqlValuesArgs&& args) {
    return new TYqlValuesNode(std::move(position), std::move(args));
}

TSourcePtr BuildYqlSelect(TPosition position, TYqlSelectArgs&& args) {
    return new TYqlSelectNode(std::move(position), std::move(args));
}

TNodePtr WrapYqlSelectSubExpr(TNodePtr node) {
    if (IsYqlSource(node)) {
        node = BuildYqlScalarSubquery(std::move(node));
    }
    return node;
}

TNodePtr BuildYqlScalarSubquery(TNodePtr node) {
    TYqlSubLinkNode::TScalar variant = {};
    return new TYqlSubLinkNode(std::move(node), variant);
}

TNodePtr BuildYqlExistsSubquery(TNodePtr node) {
    TYqlSubLinkNode::TExists variant = {};
    return new TYqlSubLinkNode(std::move(node), variant);
}

TNodePtr BuildYqlInSubquery(TNodePtr node, TNodePtr expression) {
    TYqlSubLinkNode::TIn variant = {
        .Expression = std::move(expression),
    };
    return new TYqlSubLinkNode(std::move(node), std::move(variant));
}

TNodePtr BuildYqlStatement(TNodePtr node) {
    return new TYqlStatementNode(std::move(node));
}

} // namespace NSQLTranslationV1

// TODO(YQL-21521): use GENERATE_ENUM_SERIALIZATION
Y_DECLARE_OUT_SPEC(, NSQLTranslationV1::EYqlSetOp, out, value) {
    switch (value) {
        case NSQLTranslationV1::EYqlSetOp::Push:
            out << "push";
            break;
        case NSQLTranslationV1::EYqlSetOp::Union:
            out << "union";
            break;
        case NSQLTranslationV1::EYqlSetOp::UnionAll:
            out << "union_all";
            break;
        case NSQLTranslationV1::EYqlSetOp::Except:
            out << "except";
            break;
        case NSQLTranslationV1::EYqlSetOp::ExceptAll:
            out << "except_all";
            break;
        case NSQLTranslationV1::EYqlSetOp::Intersect:
            out << "intersect";
            break;
        case NSQLTranslationV1::EYqlSetOp::IntersectAll:
            out << "intersect_all";
            break;
    }
}
