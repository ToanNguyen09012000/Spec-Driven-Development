// Allocation-free serialization for hot paths.
// Container CPU and memory are billed directly; allocation rate drives GC
// pressure, which drives CPU, which drives instance count, which drives cost.

using System.Buffers;
using System.Text.Json;

namespace BuildingBlocks.Serialization;

public static class MessageSerializer
{
    private static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web);

    /// <summary>Serializes into a caller-provided buffer. Zero allocation.</summary>
    public static int Serialize<T>(in T value, Span<byte> destination)
    {
        var writer = new Utf8JsonWriter(destination);
        JsonSerializer.Serialize(writer, value, Options);
        return (int)writer.BytesWritten;
    }

    /// <summary>Serializes via a pooled buffer. Returns a copy, safe to hand to a producer.</summary>
    public static byte[] SerializeToPooled<T>(in T value, int bufferSize = 4096)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(bufferSize);
        try
        {
            var written = Serialize(value, buffer);
            return buffer.AsSpan(0, written).ToArray();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    public static T? Deserialize<T>(ReadOnlySpan<byte> payload)
        => JsonSerializer.Deserialize<T>(payload, Options);
}
