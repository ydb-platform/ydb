package main

import (
	"context"
	"encoding/base64"
	"fmt"
	"os"
	"sync/atomic"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var sequence atomic.Uint64

func emit(id uint64, kind string, message any) {
	data, err := proto.Marshal(message.(proto.Message))
	if err != nil {
		panic(err)
	}
	fmt.Printf("LP %d %s %s\n", id, kind, base64.StdEncoding.EncodeToString(data))
}

func trace(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, next grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	if method != "/Ydb.Discovery.V1.DiscoveryService/ListEndpoints" {
		return next(ctx, method, req, reply, cc, opts...)
	}
	id := sequence.Add(1)
	emit(id, "send", req)
	err := next(ctx, method, req, reply, cc, opts...)
	if err == nil {
		emit(id, "recv", reply)
	} else {
		fmt.Printf("LP %d error %d\n", id, status.Code(err))
	}
	return err
}

func main() {
	scheme := "grpc://"
	opts := []ydb.Option{ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(trace)))}
	if ca := os.Getenv("LP_CA"); ca != "" {
		scheme = "grpcs://"
		opts = append(opts, ydb.WithCertificatesFromFile(ca))
	}
	if token := os.Getenv("YDB_TOKEN"); token != "" {
		opts = append(opts, ydb.WithAccessTokenCredentials(token))
	} else {
		opts = append(opts, ydb.WithAnonymousCredentials())
	}
	ctx := context.Background()
	db, err := ydb.Open(ctx, scheme+os.Getenv("LP_ADDR")+os.Getenv("LP_DB"), opts...)
	if err != nil {
		panic(err)
	}
	defer db.Close(ctx)
	os.Stdin.Read(make([]byte, 1))
}
