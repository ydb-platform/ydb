import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.concurrent.atomic.AtomicLong;

import com.google.protobuf.MessageLite;
import io.grpc.*;
import tech.ydb.auth.TokenAuthProvider;
import tech.ydb.core.grpc.GrpcTransport;

public class Probe implements ClientInterceptor {
    private final AtomicLong sequence = new AtomicLong();

    private static void emit(long id, String kind, Object message) {
        byte[] data = ((MessageLite) message).toByteArray();
        System.out.println("LP " + id + " " + kind + " " + Base64.getEncoder().encodeToString(data));
    }

    @Override
    public <Q, R> ClientCall<Q, R> interceptCall(MethodDescriptor<Q, R> method, CallOptions options, Channel next) {
        var call = next.newCall(method, options);
        if (!method.getFullMethodName().equals("Ydb.Discovery.V1.DiscoveryService/ListEndpoints")) {
            return call;
        }
        long id = sequence.incrementAndGet();
        return new ForwardingClientCall.SimpleForwardingClientCall<>(call) {
            @Override
            public void sendMessage(Q request) {
                emit(id, "send", request);
                super.sendMessage(request);
            }

            @Override
            public void start(Listener<R> listener, Metadata headers) {
                super.start(new ForwardingClientCallListener.SimpleForwardingClientCallListener<>(listener) {
                    @Override
                    public void onMessage(R response) {
                        emit(id, "recv", response);
                        super.onMessage(response);
                    }

                    @Override
                    public void onClose(Status status, Metadata trailers) {
                        if (!status.isOk()) {
                            System.out.println("LP " + id + " error " + status.getCode().value());
                        }
                        super.onClose(status, trailers);
                    }
                }, headers);
            }
        };
    }

    public static void main(String[] args) throws Exception {
        Probe observer = new Probe();
        var builder = GrpcTransport.forEndpoint(System.getenv("LP_ADDR"), System.getenv("LP_DB"))
                .addChannelInitializer(channel -> channel.intercept(observer));
        String ca = System.getenv("LP_CA");
        if (ca != null && !ca.isEmpty()) {
            builder.withSecureConnection(Files.readAllBytes(Path.of(ca)));
        }
        String token = System.getenv("YDB_TOKEN");
        if (token != null && !token.isEmpty()) {
            builder.withAuthProvider(new TokenAuthProvider(token));
        }
        try (GrpcTransport transport = builder.build()) {
            System.in.read();
        }
    }
}
