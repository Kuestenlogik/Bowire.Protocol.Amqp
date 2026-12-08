// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text;
using System.Text.Json;
using RabbitMQ.Client;

namespace Kuestenlogik.Bowire.Protocol.Amqp.Tests.Integration;

/// <summary>
/// Bowire #1125 — the W3C trace context over AMQP, against real brokers: a
/// send carries the call's <c>traceparent</c> and <c>tracestate</c> (headers
/// on RabbitMQ's 0-9-1, application properties on Artemis's 1.0), and a
/// received message's land in its frame, the <c>traceparent</c> as the
/// frame's top-level field.
/// </summary>
[Trait("Category", "Docker")]
public sealed class AmqpTraceContextE2ETests
    : IClassFixture<RabbitMqContainerFixture>, IClassFixture<ArtemisContainerFixture>
{
    private const string TraceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    private readonly RabbitMqContainerFixture _rabbit;
    private readonly ArtemisContainerFixture _artemis;
    private readonly BowireAmqpProtocol _protocol = new();

    public AmqpTraceContextE2ETests(RabbitMqContainerFixture rabbit, ArtemisContainerFixture artemis)
    {
        _rabbit = rabbit;
        _artemis = artemis;
    }

    private static Dictionary<string, string> Traced(string? routingKey = null)
    {
        var metadata = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["traceparent"] = TraceParent,
            ["tracestate"] = "vendor=1",
            ["x-other"] = "no",
            ["receiveTimeoutSeconds"] = "5",
        };
        if (routingKey is not null) metadata["routingKey"] = routingKey;
        return metadata;
    }

    [Fact]
    public async Task An_Amqp091_Publish_Carries_The_Trace_Context_In_Its_Headers_And_The_Frame_Names_It()
    {
        var ct = TestContext.Current.CancellationToken;
        const string queue = "trace.v091";
        await DeclareQueueAsync(queue, ct);
        var url = _rabbit.AmqpUrl + "?_receiveTimeout=5";

        // A queue keeps what is published to it: publish, then consume.
        var published = await _protocol.InvokeAsync(url, "(default)", BowireAmqpProtocol.SendMethodName,
            ["""{"order":42}"""], showInternalServices: false, metadata: Traced(routingKey: queue), ct: ct);
        Assert.True(published.Status == "OK", published.Status);
        var plain = await _protocol.InvokeAsync(url, "(default)", BowireAmqpProtocol.SendMethodName,
            ["""{"order":43}"""], showInternalServices: false,
            metadata: new Dictionary<string, string> { ["routingKey"] = queue }, ct: ct);
        Assert.True(plain.Status == "OK", plain.Status);

        var frames = await FramesAsync(url, queue, count: 2, ct);

        using var traced = JsonDocument.Parse(frames[0]);
        Assert.Equal(TraceParent, traced.RootElement.GetProperty("traceparent").GetString());
        var headers = traced.RootElement.GetProperty("headers");
        Assert.Equal("vendor=1", headers.GetProperty("tracestate").GetString());
        Assert.False(headers.TryGetProperty("x-other", out _)); // only the trace context goes out

        using var untraced = JsonDocument.Parse(frames[1]);
        Assert.False(untraced.RootElement.TryGetProperty("headers", out _));
        Assert.False(untraced.RootElement.TryGetProperty("traceparent", out _));
    }

    [Fact]
    public async Task An_Amqp10_Send_Carries_The_Trace_Context_In_Its_Application_Properties_And_The_Frame_Names_It()
    {
        var ct = TestContext.Current.CancellationToken;
        // The anycast queue is shared with other tests: read until this one's message comes back.
        var run = Guid.NewGuid().ToString("N");
        var sent = await _protocol.InvokeAsync(_artemis.Amqp10Url, "orders", BowireAmqpProtocol.SendMethodName,
            [$$"""{"run":"{{run}}"}"""], showInternalServices: false, metadata: Traced(), ct: ct);
        Assert.True(sent.Status == "OK", sent.Status);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(TimeSpan.FromSeconds(30));
        string? frame = null;
        await foreach (var f in _protocol.InvokeStreamAsync(_artemis.Amqp10Url, "orders", BowireAmqpProtocol.ReceiveMethodName,
            [], showInternalServices: false, metadata: Traced(), ct: cts.Token))
        {
            if (!f.Contains(run, StringComparison.Ordinal)) continue;
            frame = f;
            break;
        }

        Assert.NotNull(frame);
        using var doc = JsonDocument.Parse(frame);
        Assert.Equal(TraceParent, doc.RootElement.GetProperty("traceparent").GetString());
        var properties = doc.RootElement.GetProperty("applicationProperties");
        Assert.Equal("vendor=1", properties.GetProperty("tracestate").GetString());
        Assert.False(properties.TryGetProperty("x-other", out _));
    }

    private async Task DeclareQueueAsync(string queue, CancellationToken ct)
    {
        var factory = new ConnectionFactory { Uri = new Uri(_rabbit.AmqpUrl) };
        await using var conn = await factory.CreateConnectionAsync(ct);
        await using var ch = await conn.CreateChannelAsync(cancellationToken: ct);
        await ch.QueueDeclareAsync(queue, durable: false, exclusive: false, autoDelete: false, arguments: null, noWait: false, cancellationToken: ct);
        await ch.QueuePurgeAsync(queue, ct);
    }

    private async Task<List<string>> FramesAsync(string url, string queue, int count, CancellationToken ct)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(TimeSpan.FromSeconds(30));
        var frames = new List<string>();
        await foreach (var frame in _protocol.InvokeStreamAsync(url, queue, BowireAmqpProtocol.ReceiveMethodName,
            [], showInternalServices: false, metadata: null, ct: cts.Token))
        {
            frames.Add(frame);
            if (frames.Count == count) break;
        }
        Assert.Equal(count, frames.Count);
        return frames;
    }
}
