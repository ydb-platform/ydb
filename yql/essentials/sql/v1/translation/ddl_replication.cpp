#include "ddl_replication.h"

#include "context.h"
#include "object_processing.h"

#include <yql/essentials/core/sql_types/yql_callable_names.h>

using namespace NYql;

namespace NSQLTranslationV1 {

class TAsyncReplication
    : public TAstListNode,
      protected TObjectOperatorContext {
protected:
    virtual INode::TPtr FillOptions(INode::TPtr options) const = 0;

public:
    explicit TAsyncReplication(TPosition pos, TString id, TString mode, const TObjectOperatorContext& context)
        : TAstListNode(pos)
        , TObjectOperatorContext(context)
        , Id_(std::move(id))
        , Mode_(std::move(mode))
    {
    }

    bool DoInit(TContext& ctx, ISource* src) override {
        Scoped_->UseCluster(ServiceId, Cluster);

        auto keys = Y("Key", Q(Y(Q("replication"), Y("String", BuildQuotedAtom(Pos_, Id_)))));
        auto options = FillOptions(Y(Q(Y(Q("mode"), Q(Mode_)))));

        Add("block", Q(Y(
                         Y("let", "sink", Y("DataSink", BuildQuotedAtom(Pos_, ServiceId), Scoped_->WrapCluster(Cluster, ctx))),
                         Y("let", "world", Y(TString(WriteName), "world", "sink", keys, Y("Void"), Q(options))),
                         Y("return", ctx.PragmaAutoCommit ? Y(TString(CommitName), "world", "sink") : AstNode("world")))));

        return TAstListNode::DoInit(ctx, src);
    }

    TPtr DoClone() const final {
        return {};
    }

private:
    const TString Id_;
    const TString Mode_;

}; // TAsyncReplication

class TCreateAsyncReplication final: public TAsyncReplication {
public:
    explicit TCreateAsyncReplication(TPosition pos, const TString& id,
                                     std::vector<std::pair<TString, TString>>&& targets,
                                     std::map<TString, TNodePtr>&& settings,
                                     const TObjectOperatorContext& context)
        : TAsyncReplication(pos, id, "create", context)
        , Targets_(std::move(targets))
        , Settings_(std::move(settings))
    {
    }

protected:
    INode::TPtr FillOptions(INode::TPtr options) const override {
        if (!Targets_.empty()) {
            auto targets = Y();
            for (auto&& [remote, local] : Targets_) {
                auto target = Y();
                target = L(target, Q(Y(Q("remote"), Q(remote))));
                target = L(target, Q(Y(Q("local"), Q(local))));
                targets = L(targets, Q(target));
            }
            options = L(options, Q(Y(Q("targets"), Q(targets))));
        }

        if (!Settings_.empty()) {
            auto settings = Y();
            for (auto&& [k, v] : Settings_) {
                if (v) {
                    settings = L(settings, Q(Y(BuildQuotedAtom(Pos_, k), v)));
                } else {
                    settings = L(settings, Q(Y(BuildQuotedAtom(Pos_, k))));
                }
            }
            options = L(options, Q(Y(Q("settings"), Q(settings))));
        }

        return options;
    }

private:
    std::vector<std::pair<TString, TString>> Targets_; // (remote, local)
    std::map<TString, TNodePtr> Settings_;

}; // TCreateAsyncReplication

TNodePtr BuildCreateAsyncReplication(TPosition pos, const TString& id,
                                     std::vector<std::pair<TString, TString>>&& targets,
                                     std::map<TString, TNodePtr>&& settings,
                                     const TObjectOperatorContext& context)
{
    return new TCreateAsyncReplication(pos, id, std::move(targets), std::move(settings), context);
}

class TDropAsyncReplication final: public TAsyncReplication {
public:
    explicit TDropAsyncReplication(TPosition pos, const TString& id, const TString& mode, const TObjectOperatorContext& context)
        : TAsyncReplication(pos, id, mode, context)
    {
    }

protected:
    INode::TPtr FillOptions(INode::TPtr options) const override {
        return options;
    }

}; // TDropAsyncReplication

TNodePtr BuildDropAsyncReplication(TPosition pos, const TString& id, const TString& mode, const TObjectOperatorContext& context) {
    return new TDropAsyncReplication(pos, id, mode, context);
}

class TAlterAsyncReplication final: public TAsyncReplication {
public:
    explicit TAlterAsyncReplication(TPosition pos, const TString& id,
                                    std::map<TString, TNodePtr>&& settings,
                                    const TObjectOperatorContext& context)
        : TAsyncReplication(pos, id, "alter", context)
        , Settings_(std::move(settings))
    {
    }

protected:
    INode::TPtr FillOptions(INode::TPtr options) const override {
        if (!Settings_.empty()) {
            auto settings = Y();
            for (auto&& [k, v] : Settings_) {
                if (v) {
                    settings = L(settings, Q(Y(BuildQuotedAtom(Pos_, k), v)));
                } else {
                    settings = L(settings, Q(Y(BuildQuotedAtom(Pos_, k))));
                }
            }
            options = L(options, Q(Y(Q("settings"), Q(settings))));
        }

        return options;
    }

private:
    std::map<TString, TNodePtr> Settings_;

}; // TAlterAsyncReplication

TNodePtr BuildAlterAsyncReplication(TPosition pos, const TString& id,
                                    std::map<TString, TNodePtr>&& settings,
                                    const TObjectOperatorContext& context)
{
    return new TAlterAsyncReplication(pos, id, std::move(settings), context);
}

} // namespace NSQLTranslationV1
