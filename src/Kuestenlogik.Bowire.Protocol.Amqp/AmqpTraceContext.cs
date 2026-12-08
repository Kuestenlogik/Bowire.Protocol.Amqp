// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0

using System.Globalization;
using System.Text;
using System.Text.Json;

namespace Kuestenlogik.Bowire.Protocol.Amqp;

/// <summary>
/// #1125 (Bowire) — the W3C trace context on AMQP. A send carries the call's
/// <c>traceparent</c> and <c>tracestate</c>: in the message's headers on
/// AMQP 0-9-1, in its application properties on AMQP 1.0. A received
/// message's headers or application properties land in its frame, its
/// <c>traceparent</c> as the frame's top-level <c>traceparent</c> field, the
/// frame-semantics convention for a trace context.
/// </summary>
internal static class AmqpTraceContext
{
    private static readonly string[] s_names = ["traceparent", "tracestate"];

    /// <summary>The call's trace context, under the names the W3C gives it; empty when it has none.</summary>
    public static IReadOnlyList<KeyValuePair<string, string>> From(IReadOnlyDictionary<string, string>? metadata)
    {
        if (metadata is null) return [];
        var context = new List<KeyValuePair<string, string>>();
        foreach (var (name, value) in metadata)
        {
            if (string.IsNullOrEmpty(value)) continue;
            var known = s_names.FirstOrDefault(n => string.Equals(n, name, StringComparison.OrdinalIgnoreCase));
            if (known is not null) context.Add(new(known, value));
        }
        return context;
    }

    /// <summary>
    /// A received message's headers or application properties as text, or
    /// null when it has none. AMQP 0-9-1 strings arrive as bytes (UTF-8);
    /// other values as their invariant text.
    /// </summary>
    public static Dictionary<string, string>? Of(IEnumerable<KeyValuePair<string, object?>>? properties)
    {
        if (properties is null) return null;
        var map = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (name, value) in properties)
        {
            map[name] = value switch
            {
                null => string.Empty,
                byte[] bytes => Encoding.UTF8.GetString(bytes),
                string text => text,
                IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
                _ => value.ToString() ?? string.Empty,
            };
        }
        return map.Count > 0 ? map : null;
    }

    /// <summary>
    /// Write a message's properties under <paramref name="propertyName"/>
    /// and their <c>traceparent</c> as the frame's, when it has any; a frame
    /// without them stays as it was.
    /// </summary>
    public static void Write(Utf8JsonWriter writer, string propertyName, Dictionary<string, string>? properties)
    {
        if (properties is null) return;
        writer.WriteStartObject(propertyName);
        foreach (var (name, value) in properties) writer.WriteString(name, value);
        writer.WriteEndObject();
        var traceParent = properties.FirstOrDefault(p => string.Equals(p.Key, "traceparent", StringComparison.OrdinalIgnoreCase)).Value;
        if (!string.IsNullOrEmpty(traceParent)) writer.WriteString("traceparent", traceParent);
    }
}
