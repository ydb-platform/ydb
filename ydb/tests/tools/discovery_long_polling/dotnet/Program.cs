using System.Buffers.Binary;
using System.Net;
using System.Security.Cryptography.X509Certificates;
using Grpc.Net.Client;
using Ydb.Sdk;
using Ydb.Sdk.Ado;
using Ydb.Sdk.Auth;
using Ydb.Sdk.Pool;

var endpoint = new Uri("http://" + Environment.GetEnvironmentVariable("LP_ADDR"));
var ca = Environment.GetEnvironmentVariable("LP_CA");
var token = Environment.GetEnvironmentVariable("YDB_TOKEN");
var settings = new YdbConnectionStringBuilder
{
    Host = endpoint.Host,
    Port = endpoint.Port,
    Database = Environment.GetEnvironmentVariable("LP_DB")!,
    UseTls = !string.IsNullOrEmpty(ca),
    CredentialsProvider = string.IsNullOrEmpty(token) ? null : new TokenProvider(token)
};

// In 0.38.2 the class holding the factory overload is internal.
var create = typeof(IDriver).Assembly.GetType("Ydb.Sdk.Driver", true)!.GetMethod("CreateInitialized")!;
var task = (Task)create.Invoke(null, [settings, new Channels(ca)])!;
await task;
await using var driver = (IDriver)task.GetType().GetProperty("Result")!.GetValue(task)!;
if (!driver.RegisterOwner()) throw new InvalidOperationException("Driver is disposed");
Console.ReadLine();

sealed class Channels(string? ca) : IChannelFactory<GrpcChannel>
{
    public GrpcChannel CreateChannel(string endpoint)
    {
        var sockets = new SocketsHttpHandler();
        if (!string.IsNullOrEmpty(ca))
        {
            var policy = new X509ChainPolicy { TrustMode = X509ChainTrustMode.CustomRootTrust };
            policy.CustomTrustStore.ImportFromPemFile(ca);
            sockets.SslOptions.CertificateChainPolicy = policy;
        }
        return GrpcChannel.ForAddress(endpoint, new GrpcChannelOptions
        {
            HttpHandler = new Trace(sockets),
            DisposeHttpClient = true
        });
    }
}

sealed class Trace(HttpMessageHandler inner) : DelegatingHandler(inner)
{
    private static long sequence;

    static async Task Emit(long id, string kind, HttpContent content, CancellationToken ct)
    {
        // Unary gRPC frame. ReadAsByteArrayAsync buffers the body for the original reader.
        var data = await content.ReadAsByteArrayAsync(ct);
        if (data.Length < 5 || data[0] != 0 ||
            BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(1)) != data.Length - 5)
            throw new InvalidDataException("Expected one uncompressed discovery message");
        Console.WriteLine($"LP {id} {kind} {Convert.ToBase64String(data, 5, data.Length - 5)}");
    }

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
    {
        if (request.RequestUri?.AbsolutePath != "/Ydb.Discovery.V1.DiscoveryService/ListEndpoints")
            return await base.SendAsync(request, ct);

        var id = Interlocked.Increment(ref sequence);
        try
        {
            await Emit(id, "send", request.Content!, ct);
            var response = await base.SendAsync(request, ct);
            await response.Content.LoadIntoBufferAsync(ct);
            if (response.Headers.TryGetValues("grpc-status", out var codes) ||
                response.TrailingHeaders.TryGetValues("grpc-status", out codes))
            {
                if (codes.First() != "0")
                {
                    Console.WriteLine($"LP {id} error {codes.First()}");
                    return response;
                }
            }
            await Emit(id, "recv", response.Content, ct);
            return response;
        }
        catch (Exception e)
        {
            Console.WriteLine($"LP {id} error {e.GetType().Name}");
            throw;
        }
    }
}
