#pragma once

#include <ydb/library/yql/providers/generic/connector/libcpp/client.h>

namespace NYql::NConnector::NTest {

template <class TResponse>
class TStreamIteratorMock: public IStreamIterator<TResponse> {
public:
    using TPtr = typename std::shared_ptr<TStreamIteratorMock<TResponse>>;

    explicit TStreamIteratorMock(NYdbGrpc::TGrpcStatus finalStatus = { grpc::StatusCode::OUT_OF_RANGE, "Read EOF" })
        : FinalStatus_(std::move(finalStatus))
    {
    }

    virtual TAsyncResult<TResponse> ReadNext() override {
        if (Index_ < Responses_.size()) {
            // return predefined message
            auto future = NThreading::MakeFuture<TResult<TResponse>>({ NYdbGrpc::TGrpcStatus(), Responses_[Index_] });
            Index_++;
            return future;
        }

        return NThreading::MakeFuture<TResult<TResponse>>({ FinalStatus_, std::nullopt });
    }

    TVector<TResponse>& Responses() {
        return Responses_;
    }

    ~TStreamIteratorMock() {
    }

private:
    TVector<TResponse> Responses_;
    std::size_t Index_ = 0;
    NYdbGrpc::TGrpcStatus FinalStatus_;
};

using TListSplitsStreamIteratorMock = TStreamIteratorMock<NApi::TListSplitsResponse>;
using TReadSplitsStreamIteratorMock = TStreamIteratorMock<NApi::TReadSplitsResponse>;
}   // namespace NYql::NConnector::NTest
