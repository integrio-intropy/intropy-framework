using Dapr.AppCallback.Autogen.Grpc.v1;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Grpc.Net.Client;

namespace Intropy.Framework.Hosting.Test.Messaging;

/// <summary>Calls a component's Dapr app callback the way the sidecar does.</summary>
internal sealed class AppCallbackClient : IDisposable
{
    private static readonly string Service = AppCallback.Descriptor.FullName;
    private readonly GrpcChannel _channel;
    private readonly CallInvoker _invoker;

    public AppCallbackClient(int port)
    {
        _channel = GrpcChannel.ForAddress($"http://127.0.0.1:{port}");
        _invoker = _channel.CreateCallInvoker();
    }

    public Task<ListInputBindingsResponse> ListInputBindingsAsync() =>
        CallAsync("ListInputBindings", new Empty(), ListInputBindingsResponse.Parser);

    public Task<ListTopicSubscriptionsResponse> ListTopicSubscriptionsAsync() =>
        CallAsync("ListTopicSubscriptions", new Empty(), ListTopicSubscriptionsResponse.Parser);

    /// <summary>Triggers the input binding <paramref name="name"/>, with the sidecar's trace
    /// context when <paramref name="traceParent"/> is set.</summary>
    public Task<BindingEventResponse> TriggerAsync(string name, string? traceParent = null) =>
        CallAsync("OnBindingEvent", new BindingEventRequest { Name = name }, BindingEventResponse.Parser,
            traceParent is null ? null : new Metadata { { "traceparent", traceParent } });

    public Task<TopicEventResponse> OnTopicEventAsync(TopicEventRequest request) =>
        CallAsync("OnTopicEvent", request, TopicEventResponse.Parser);

    /// <summary>Waits until the callback answers, for a component that starts it in the background.</summary>
    public async Task WaitUntilListeningAsync()
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (true)
        {
            try
            {
                await ListTopicSubscriptionsAsync();
                return;
            }
            catch (RpcException) when (DateTime.UtcNow < deadline)
            {
                await Task.Delay(20);
            }
        }
    }

    public void Dispose() => _channel.Dispose();

    private async Task<TResponse> CallAsync<TRequest, TResponse>(string method, TRequest request,
        MessageParser<TResponse> parser, Metadata? headers = null)
        where TRequest : class, IMessage<TRequest>
        where TResponse : class, IMessage<TResponse>
    {
        var descriptor = new Method<TRequest, TResponse>(MethodType.Unary, Service, method,
            Marshallers.Create<TRequest>(r => r.ToByteArray(), _ => throw new NotSupportedException()),
            Marshallers.Create(r => r.ToByteArray(), parser.ParseFrom));
        return await _invoker.AsyncUnaryCall(descriptor, null, new CallOptions(headers), request);
    }
}
