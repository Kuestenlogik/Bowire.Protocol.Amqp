// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Text;
using System.Text.Json;

namespace Kuestenlogik.Bowire.Protocol.Amqp.Tests;

/// <summary>
/// Bowire #1125 — which of a call's metadata go out as the trace context,
/// and how a received message's properties read as text.
/// </summary>
public sealed class AmqpTraceContextTests
{
    private const string TraceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    [Fact]
    public void Only_The_Trace_Context_Goes_Out_Under_Its_Own_Name()
    {
        var context = AmqpTraceContext.From(new Dictionary<string, string>
        {
            ["TraceParent"] = TraceParent,
            ["tracestate"] = "vendor=1",
            ["tracestate-empty"] = "",
            ["x-other"] = "no",
        });

        Assert.Equal(
            [new("traceparent", TraceParent), new("tracestate", "vendor=1")],
            context.OrderBy(p => p.Key, StringComparer.Ordinal));
        Assert.Empty(AmqpTraceContext.From(null));
    }

    [Fact]
    public void Received_Properties_Read_As_Text()
    {
        var map = AmqpTraceContext.Of(new Dictionary<string, object?>
        {
            ["traceparent"] = Encoding.UTF8.GetBytes(TraceParent), // 0-9-1 strings arrive as bytes
            ["retries"] = 3,
            ["ratio"] = 0.5,
            ["note"] = null,
        });

        Assert.Equal(TraceParent, map!["traceparent"]);
        Assert.Equal("3", map["retries"]);
        Assert.Equal("0.5", map["ratio"]);
        Assert.Equal("", map["note"]);
        Assert.Null(AmqpTraceContext.Of(null));
        Assert.Null(AmqpTraceContext.Of(new Dictionary<string, object?>()));
    }

    [Fact]
    public void A_Frame_Names_The_Traceparent_Only_Where_There_Is_One()
    {
        Assert.Equal("""{"headers":{"TraceParent":"x"},"traceparent":"x"}""",
            Write(new() { ["TraceParent"] = "x" }));
        Assert.Equal("""{"headers":{"tenant":"a"}}""", Write(new() { ["tenant"] = "a" }));
        Assert.Equal("{}", Write(null));
    }

    private static string Write(Dictionary<string, string>? properties)
    {
        using var stream = new MemoryStream();
        using (var writer = new Utf8JsonWriter(stream))
        {
            writer.WriteStartObject();
            AmqpTraceContext.Write(writer, "headers", properties);
            writer.WriteEndObject();
        }
        return Encoding.UTF8.GetString(stream.ToArray());
    }
}
