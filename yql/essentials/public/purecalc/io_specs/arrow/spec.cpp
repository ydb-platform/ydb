#include "spec.h"

#include <yql/essentials/public/purecalc/interface/arrow.h>

#include <yql/essentials/public/udf/arrow/udf_arrow_helpers.h>
#include <yql/essentials/utils/yql_panic.h>

#include <utility>
#include <type_traits>

using namespace NYql::NPureCalc;
using namespace NKikimr::NUdf;

using IArrowIStream = typename TInputSpecTraits<TArrowInputSpec>::IInputStream;
using InputItemType = typename TInputSpecTraits<TArrowInputSpec>::TInputItemType;
using OutputItemType = typename TOutputSpecTraits<TArrowOutputSpec>::TOutputItemType;
using PullListReturnType = typename TOutputSpecTraits<TArrowOutputSpec>::TPullListReturnType;
using PullStreamReturnType = typename TOutputSpecTraits<TArrowOutputSpec>::TPullStreamReturnType;
using ConsumerType = typename TInputSpecTraits<TArrowInputSpec>::TConsumerType;

namespace {

template <typename T>
inline TVector<THolder<T>> VectorFromHolder(THolder<T> holder) {
    TVector<THolder<T>> result;
    result.push_back(std::move(holder));
    return result;
}

class TArrowIStreamImpl: public IArrowIStream {
private:
    IArrowIStream* Underlying_;
    // If we own Underlying_, than Owned_ == Underlying_;
    // otherwise Owned_ is nullptr.
    THolder<IArrowIStream> Owned_;

    TArrowIStreamImpl(IArrowIStream* underlying, THolder<IArrowIStream> owned)
        : Underlying_(underlying)
        , Owned_(std::move(owned))
    {
    }

public:
    explicit TArrowIStreamImpl(THolder<IArrowIStream> stream)
        : TArrowIStreamImpl(stream.Get(), nullptr)
    {
        Owned_ = std::move(stream);
    }

    explicit TArrowIStreamImpl(IArrowIStream* stream)
        : TArrowIStreamImpl(stream, nullptr)
    {
    }

    InputItemType Fetch() override {
        return Underlying_->Fetch();
    }
};

/**
 * Converts input Datums to unboxed values.
 */
class TArrowInputConverter {
protected:
    IWorker* Worker_;
    TVector<ui32> DatumToMemberIDMap_;
    size_t BatchLengthID_;

public:
    explicit TArrowInputConverter(
        const TArrowInputSpec& inputSpec,
        ui32 index,
        IWorker* worker)
        : Worker_(worker)
    {
        const NYT::TNode& inputSchema = inputSpec.GetSchema(index);
        // Infer omitted schemas from the worker.
        const NYT::TNode& schema = inputSchema.IsEntity()
                                       ? worker->MakeInputSchema(index)
                                       : inputSchema;

        const auto& helper = worker->GetTypeInfoHelper();
        const TStructTypeInspector type(*helper, worker->GetUdfRawInputType(index));

        Y_ENSURE(type);
        Y_ENSURE(schema.ChildAsString(0) == "StructType");

        const auto& members = schema.ChildAsList(1);
        DatumToMemberIDMap_.resize(members.size());

        for (size_t i = 0; i < DatumToMemberIDMap_.size(); i++) {
            const auto& name = members[i].ChildAsString(0);
            const auto& memberIndex = type.GetMemberIndex(TStringRef(name.data(), name.size()));
            Y_ENSURE(memberIndex != Max<ui32>());
            DatumToMemberIDMap_[i] = memberIndex;
        }
        const auto& batchLengthID = type.GetMemberIndex(TStringRef(PurecalcBlockColumnLength.data(), PurecalcBlockColumnLength.size()));
        Y_ENSURE(batchLengthID != Max<ui32>());
        BatchLengthID_ = batchLengthID;
    }

    void DoConvert(arrow::compute::ExecBatch* batch, TUnboxedValue& result) {
        size_t nvalues = DatumToMemberIDMap_.size();
        Y_ENSURE(nvalues == static_cast<size_t>(batch->num_values()));

        TUnboxedValue* datums = nullptr;
        result = Worker_->GetValueBuilder()->NewArray(static_cast<ui32>(nvalues + 1), datums);
        for (size_t i = 0; i < nvalues; i++) {
            const ui32 id = DatumToMemberIDMap_[i];
            datums[id] = MakeArrowBlock(*Worker_, std::move(batch->values[i]));
        }
        arrow::Datum length(std::make_shared<arrow::UInt64Scalar>(batch->length));
        datums[BatchLengthID_] = MakeArrowBlock(*Worker_, std::move(length));
    }
};

/**
 * Converts unboxed values to output Datums (single-output program case).
 */
class TArrowOutputConverter {
protected:
    TVector<ui32> DatumToMemberIDMap_;
    THolder<arrow::compute::ExecBatch> Batch_;
    size_t BatchLengthID_;
    bool UntrackBatch_;

public:
    explicit TArrowOutputConverter(
        const TArrowOutputSpec& outputSpec,
        IWorker* worker)
        : UntrackBatch_(outputSpec.UntrackBatches())
    {
        Batch_.Reset(new arrow::compute::ExecBatch);

        const NYT::TNode& outputSchema = outputSpec.GetSchema();
        // Infer omitted schemas from the worker.
        const NYT::TNode& schema = outputSchema.IsEntity()
                                       ? worker->MakeOutputSchema()
                                       : outputSchema;

        const auto& helper = worker->GetTypeInfoHelper();
        const TStructTypeInspector type(*helper, worker->GetUdfRawOutputType());

        Y_ENSURE(type);
        Y_ENSURE(schema.ChildAsString(0) == "StructType");

        const auto& members = schema.ChildAsList(1);
        DatumToMemberIDMap_.resize(members.size());

        for (size_t i = 0; i < DatumToMemberIDMap_.size(); i++) {
            const auto& name = members[i].ChildAsString(0);
            const auto& memberIndex = type.GetMemberIndex(TStringRef(name.data(), name.size()));
            Y_ENSURE(memberIndex != Max<ui32>());
            DatumToMemberIDMap_[i] = memberIndex;
        }
        const auto& batchLengthID = type.GetMemberIndex(TStringRef(PurecalcBlockColumnLength.data(), PurecalcBlockColumnLength.size()));
        Y_ENSURE(batchLengthID != Max<ui32>());
        BatchLengthID_ = batchLengthID;
    }

    OutputItemType DoConvert(TUnboxedValue value) {
        OutputItemType batch = Batch_.Get();
        size_t nvalues = DatumToMemberIDMap_.size();

        const auto& sizeValue = value.GetElement(BatchLengthID_);
        const auto& sizeDatum = ExportArrowBlock(sizeValue);
        Y_ENSURE(sizeDatum.is_scalar());
        const auto& sizeScalar = sizeDatum.scalar();
        const auto& sizeData = arrow::internal::checked_cast<const arrow::UInt64Scalar&>(*sizeScalar);
        const int64_t length = sizeData.value;

        TVector<arrow::Datum> datums(nvalues);
        for (size_t i = 0; i < nvalues; i++) {
            const ui32 id = DatumToMemberIDMap_[i];
            const auto& datumValue = value.GetElement(id);
            auto datum = ExportArrowBlock(datumValue, UntrackBatch_);
            datums[i] = datum;
            if (datum.is_scalar()) {
                continue;
            }
            Y_ENSURE(datum.length() == length);
        }

        *batch = arrow::compute::ExecBatch(std::move(datums), length);
        return batch;
    }

    void Finish() {
        Batch_.Reset();
    }
};

/**
 * Stream of unboxed values.
 * Used as an input value in pull workers.
 */
class TArrowStreamValue final: public TBoxedValue {
private:
    THolder<IArrowIStream> Underlying_;
    TArrowInputConverter Converter_;
    TWorkerAllocatorHandle Allocator_;

public:
    TArrowStreamValue(
        const TArrowInputSpec& inputSpec,
        ui32 index,
        THolder<IArrowIStream> underlying,
        IWorker* worker)
        : Underlying_(std::move(underlying))
        , Converter_(inputSpec, index, worker)
        , Allocator_(worker->GetAllocatorHandle())
    {
    }

    ~TArrowStreamValue() override {
        {
            // The handle remains valid during graph teardown, when the worker cannot be called.
            // Release this allocator before destroying a stream that may own another worker.
            auto unguard = Allocator_.Unbind();
            Underlying_.reset();
        }
    }

    bool Next(TUnboxedValue& result) override {
        arrow::compute::ExecBatch* batch;
        {
            auto unguard = Allocator_.Unbind();
            do {
                batch = Underlying_->Fetch();
            } while (batch && batch->length == 0);
        }

        if (!batch) {
            return false;
        }

        Converter_.DoConvert(batch, result);
        return true;
    }

    EFetchStatus Fetch(TUnboxedValue& result) override {
        if (Next(result)) {
            return EFetchStatus::Ok;
        } else {
            return EFetchStatus::Finish;
        }
    }
};

/**
 * Arrow input stream for unboxed value lists.
 */
class TArrowListImpl final: public IStream<OutputItemType> {
protected:
    TWorkerHolder<IPullListWorker> WorkerHolder_;
    TArrowOutputConverter Converter_;

public:
    explicit TArrowListImpl(
        const TArrowOutputSpec& outputSpec,
        TWorkerHolder<IPullListWorker> worker)
        : WorkerHolder_(std::move(worker))
        , Converter_(outputSpec, WorkerHolder_.Get())
    {
    }

    OutputItemType Fetch() override {
        auto bind = WorkerHolder_->BindTerminator();

        auto allocatorGuard = WorkerHolder_->BindAllocator();
        TUnboxedValue value;

        if (!WorkerHolder_->GetOutputIterator().Next(value)) {
            Converter_.Finish();
            WorkerHolder_->CheckState(true);
            return TOutputSpecTraits<TArrowOutputSpec>::StreamSentinel;
        }

        return Converter_.DoConvert(value);
    }
};

/**
 * Arrow input stream for unboxed value streams.
 */
class TArrowStreamImpl final: public IStream<OutputItemType> {
protected:
    TWorkerHolder<IPullStreamWorker> WorkerHolder_;
    TArrowOutputConverter Converter_;

public:
    explicit TArrowStreamImpl(const TArrowOutputSpec& outputSpec, TWorkerHolder<IPullStreamWorker> worker)
        : WorkerHolder_(std::move(worker))
        , Converter_(outputSpec, WorkerHolder_.Get())
    {
    }

    OutputItemType Fetch() override {
        auto bind = WorkerHolder_->BindTerminator();

        auto allocatorGuard = WorkerHolder_->BindAllocator();
        TUnboxedValue value;

        auto status = WorkerHolder_->GetOutput().Fetch(value);
        YQL_ENSURE(status != EFetchStatus::Yield, "Yield is not supported in pull mode");

        if (status == EFetchStatus::Finish) {
            Converter_.Finish();
            WorkerHolder_->CheckState(true);
            return TOutputSpecTraits<TArrowOutputSpec>::StreamSentinel;
        }

        return Converter_.DoConvert(value);
    }
};

/**
 * Consumer which converts Datums to unboxed values and relays them to the
 * worker. Used as a return value of the push processor's Process function.
 */
class TArrowConsumerImpl final: public IConsumer<arrow::compute::ExecBatch*> {
private:
    TWorkerHolder<IPushStreamWorker> WorkerHolder_;
    TArrowInputConverter Converter_;

public:
    explicit TArrowConsumerImpl(
        const TArrowInputSpec& inputSpec,
        TWorkerHolder<IPushStreamWorker> worker)
        : TArrowConsumerImpl(inputSpec, 0, std::move(worker))
    {
    }

    explicit TArrowConsumerImpl(
        const TArrowInputSpec& inputSpec,
        ui32 index,
        TWorkerHolder<IPushStreamWorker> worker)
        : WorkerHolder_(std::move(worker))
        , Converter_(inputSpec, index, WorkerHolder_.Get())
    {
    }

    void OnObject(arrow::compute::ExecBatch* batch) override {
        if (batch->length == 0) {
            return;
        }
        auto bind = WorkerHolder_->BindTerminator();

        auto allocatorGuard = WorkerHolder_->BindAllocator();
        TUnboxedValue result;
        Converter_.DoConvert(batch, result);
        WorkerHolder_->Push(std::move(result));
    }

    void OnFinish() override {
        auto bind = WorkerHolder_->BindTerminator();

        auto allocatorGuard = WorkerHolder_->BindAllocator();
        WorkerHolder_->OnFinish();
    }
};

/**
 * Push relay used to convert generated unboxed value to a Datum and push it to
 * the user's consumer.
 */
class TArrowPushRelayImpl: public IConsumer<const TUnboxedValue*> {
private:
    THolder<IConsumer<OutputItemType>> Underlying_;
    IWorker* Worker_;
    TArrowOutputConverter Converter_;

public:
    TArrowPushRelayImpl(
        const TArrowOutputSpec& outputSpec,
        IPushStreamWorker* worker,
        THolder<IConsumer<OutputItemType>> underlying)
        : Underlying_(std::move(underlying))
        , Worker_(worker)
        , Converter_(outputSpec, Worker_)
    {
    }

    // Push consumers are destroyed before the worker attaches its allocator for graph teardown.

    void OnObject(const TUnboxedValue* value) override {
        OutputItemType message = Converter_.DoConvert(*value);
        auto unguard = Worker_->GetAllocatorHandle().Unbind();
        Underlying_->OnObject(message);
    }

    void OnFinish() override {
        auto unguard = Worker_->GetAllocatorHandle().Unbind();
        Underlying_->OnFinish();
    }
};

template <typename TWorker>
void PrepareWorkerImpl(const TArrowInputSpec& inputSpec, TWorker* worker,
                       TVector<THolder<TArrowIStreamImpl>>&& streams) {
    YQL_ENSURE(worker->GetInputsCount() == streams.size(),
               "number of input streams should match number of inputs provided by spec");

    auto allocatorGuard = worker->BindAllocator();
    for (ui32 i = 0; i < streams.size(); i++) {
        TUnboxedValue input = TUnboxedValuePod(new TArrowStreamValue(inputSpec, i, std::move(streams[i]), worker));
        if constexpr (std::is_same_v<TWorker, IPullListWorker>) {
            input = worker->MakeForwardList(std::move(input));
        }
        worker->SetInput(std::move(input), i);
    }
}

} // namespace

TArrowInputSpec::TArrowInputSpec(const TVector<NYT::TNode>& schemas)
    : Schemas_(schemas)
{
}

const TVector<NYT::TNode>& TArrowInputSpec::GetSchemas() const {
    return Schemas_;
}

const NYT::TNode& TArrowInputSpec::GetSchema(ui32 index) const {
    return Schemas_[index];
}

void TInputSpecTraits<TArrowInputSpec>::PreparePullListWorker(
    const TArrowInputSpec& inputSpec, IPullListWorker* worker,
    IArrowIStream* stream) {
    TInputSpecTraits<TArrowInputSpec>::PreparePullListWorker(
        inputSpec, worker, TVector<IArrowIStream*>({stream}));
}

void TInputSpecTraits<TArrowInputSpec>::PreparePullListWorker(
    const TArrowInputSpec& inputSpec, IPullListWorker* worker,
    const TVector<IArrowIStream*>& streams) {
    TVector<THolder<TArrowIStreamImpl>> wrappers;
    for (auto* stream : streams) {
        wrappers.push_back(MakeHolder<TArrowIStreamImpl>(stream));
    }
    PrepareWorkerImpl(inputSpec, worker, std::move(wrappers));
}

void TInputSpecTraits<TArrowInputSpec>::PreparePullListWorker(
    const TArrowInputSpec& inputSpec, IPullListWorker* worker,
    THolder<IArrowIStream> stream) {
    TInputSpecTraits<TArrowInputSpec>::PreparePullListWorker(inputSpec, worker,
                                                             VectorFromHolder<IArrowIStream>(std::move(stream)));
}

void TInputSpecTraits<TArrowInputSpec>::PreparePullListWorker(
    const TArrowInputSpec& inputSpec, IPullListWorker* worker,
    TVector<THolder<IArrowIStream>>&& streams) {
    TVector<THolder<TArrowIStreamImpl>> wrappers;
    for (auto& stream : streams) {
        wrappers.push_back(MakeHolder<TArrowIStreamImpl>(std::move(stream)));
    }
    PrepareWorkerImpl(inputSpec, worker, std::move(wrappers));
}

void TInputSpecTraits<TArrowInputSpec>::PreparePullStreamWorker(
    const TArrowInputSpec& inputSpec, IPullStreamWorker* worker,
    IArrowIStream* stream) {
    TInputSpecTraits<TArrowInputSpec>::PreparePullStreamWorker(
        inputSpec, worker, TVector<IArrowIStream*>({stream}));
}

void TInputSpecTraits<TArrowInputSpec>::PreparePullStreamWorker(
    const TArrowInputSpec& inputSpec, IPullStreamWorker* worker,
    const TVector<IArrowIStream*>& streams) {
    TVector<THolder<TArrowIStreamImpl>> wrappers;
    for (auto* stream : streams) {
        wrappers.push_back(MakeHolder<TArrowIStreamImpl>(stream));
    }
    PrepareWorkerImpl(inputSpec, worker, std::move(wrappers));
}

void TInputSpecTraits<TArrowInputSpec>::PreparePullStreamWorker(
    const TArrowInputSpec& inputSpec, IPullStreamWorker* worker,
    THolder<IArrowIStream> stream) {
    TInputSpecTraits<TArrowInputSpec>::PreparePullStreamWorker(
        inputSpec, worker, VectorFromHolder<IArrowIStream>(std::move(stream)));
}

void TInputSpecTraits<TArrowInputSpec>::PreparePullStreamWorker(
    const TArrowInputSpec& inputSpec, IPullStreamWorker* worker,
    TVector<THolder<IArrowIStream>>&& streams) {
    TVector<THolder<TArrowIStreamImpl>> wrappers;
    for (auto& stream : streams) {
        wrappers.push_back(MakeHolder<TArrowIStreamImpl>(std::move(stream)));
    }
    PrepareWorkerImpl(inputSpec, worker, std::move(wrappers));
}

ConsumerType TInputSpecTraits<TArrowInputSpec>::MakeConsumer(
    const TArrowInputSpec& inputSpec, TWorkerHolder<IPushStreamWorker> worker) {
    return MakeHolder<TArrowConsumerImpl>(inputSpec, std::move(worker));
}

TArrowOutputSpec::TArrowOutputSpec(NYT::TNode schema, bool untrackBatches)
    : Schema_(std::move(schema))
    , UntrackBatches_(untrackBatches)
{
}

const NYT::TNode& TArrowOutputSpec::GetSchema() const {
    return Schema_;
}

bool TArrowOutputSpec::UntrackBatches() const {
    return UntrackBatches_;
}

PullListReturnType TOutputSpecTraits<TArrowOutputSpec>::ConvertPullListWorkerToOutputType(
    const TArrowOutputSpec& outputSpec, TWorkerHolder<IPullListWorker> worker) {
    return MakeHolder<TArrowListImpl>(outputSpec, std::move(worker));
}

PullStreamReturnType TOutputSpecTraits<TArrowOutputSpec>::ConvertPullStreamWorkerToOutputType(
    const TArrowOutputSpec& outputSpec, TWorkerHolder<IPullStreamWorker> worker) {
    return MakeHolder<TArrowStreamImpl>(outputSpec, std::move(worker));
}

void TOutputSpecTraits<TArrowOutputSpec>::SetConsumerToWorker(
    const TArrowOutputSpec& outputSpec, IPushStreamWorker* worker,
    THolder<IConsumer<TOutputItemType>> consumer) {
    worker->SetConsumer(MakeHolder<TArrowPushRelayImpl>(outputSpec, worker, std::move(consumer)));
}
