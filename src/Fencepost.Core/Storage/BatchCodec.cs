using System.Buffers;
using System.Buffers.Binary;
using System.Numerics;
using System.Text;

namespace Fencepost.Core.Storage;

/// <summary>Fixed-size batch header. The batch is the unit of append, checksum and idempotence.</summary>
public readonly record struct BatchHeader(
    int TotalLength,
    uint Crc,
    long BaseOffset,
    int LastOffsetDelta,
    long TimestampMs,
    long ProducerId,
    int BaseSequence,
    int RecordCount)
{
    public long LastOffset => BaseOffset + LastOffsetDelta;

    /// <summary>
    /// Derived from the offset delta, not the record count, so it survives compaction removing records.
    /// </summary>
    public int LastSequence => BaseSequence + LastOffsetDelta;
}

/// <summary>
/// On-disk batch format (little endian):
/// <code>
/// 0  length     i32   bytes following this field
/// 4  crc32c     u32   over everything from byte 8
/// 8  magic      u8
/// 9  flags      u8    reserved
/// 10 baseOffset i64
/// 18 lastDelta  i32
/// 22 timestamp  i64   broker append time, ms
/// 30 producerId i64   -1 when not idempotent
/// 38 baseSeq    i32
/// 42 count      i32
/// 46 records    varint-framed
/// </code>
/// </summary>
public static class BatchCodec
{
    public const int HeaderSize = 46;
    public const int MaxBatchBytes = 32 * 1024 * 1024;
    public const long NoProducer = -1;
    private const byte Magic = 1;
    private const int CrcStart = 8;

    /// <summary>Serialises records. Offset and timestamp are filled in later by <see cref="Stamp"/>.</summary>
    public static byte[] Encode(IReadOnlyList<RecordData> records, ProducerStamp? producer)
    {
        var items = new (int Delta, byte[]? Key, byte[]? Value, IReadOnlyList<RecordHeader>? Headers)[records.Count];
        for (var i = 0; i < records.Count; i++)
            items[i] = (i, records[i].Key, records[i].Value, records[i].Headers);
        return Write(items, records.Count - 1, producer?.ProducerId ?? NoProducer, producer?.BaseSequence ?? 0);
    }

    /// <summary>Re-encodes a batch with a subset of its records, keeping offsets, sequences and timestamp.</summary>
    public static byte[] Rewrite(in BatchHeader original, IReadOnlyList<LogRecord> survivors)
    {
        var items = new (int, byte[]?, byte[]?, IReadOnlyList<RecordHeader>?)[survivors.Count];
        for (var i = 0; i < survivors.Count; i++)
        {
            var r = survivors[i];
            items[i] = ((int)(r.Offset - original.BaseOffset), r.Key, r.Value, r.Headers);
        }

        var bytes = Write(items, original.LastOffsetDelta, original.ProducerId, original.BaseSequence);
        Stamp(bytes, original.BaseOffset, original.TimestampMs);
        return bytes;
    }

    /// <summary>Assigns the offset and timestamp and computes the checksum.</summary>
    public static void Stamp(Span<byte> batch, long baseOffset, long timestampMs)
    {
        BinaryPrimitives.WriteInt64LittleEndian(batch[10..], baseOffset);
        BinaryPrimitives.WriteInt64LittleEndian(batch[22..], timestampMs);
        BinaryPrimitives.WriteUInt32LittleEndian(batch[4..], Crc32C(batch[CrcStart..]));
    }

    /// <summary>Parses a header without checking the payload. Returns false if it cannot be a batch.</summary>
    public static bool TryReadHeader(ReadOnlySpan<byte> source, out BatchHeader header)
    {
        header = default;
        if (source.Length < HeaderSize) return false;
        var length = BinaryPrimitives.ReadInt32LittleEndian(source);
        if (length < HeaderSize - 4 || length > MaxBatchBytes || source[8] != Magic) return false;

        header = new BatchHeader(
            length + 4,
            BinaryPrimitives.ReadUInt32LittleEndian(source[4..]),
            BinaryPrimitives.ReadInt64LittleEndian(source[10..]),
            BinaryPrimitives.ReadInt32LittleEndian(source[18..]),
            BinaryPrimitives.ReadInt64LittleEndian(source[22..]),
            BinaryPrimitives.ReadInt64LittleEndian(source[30..]),
            BinaryPrimitives.ReadInt32LittleEndian(source[38..]),
            BinaryPrimitives.ReadInt32LittleEndian(source[42..]));
        return header.BaseOffset >= 0 && header.LastOffsetDelta >= 0 && header.RecordCount >= 0;
    }

    public static bool HasValidChecksum(in BatchHeader header, ReadOnlySpan<byte> batch) =>
        Crc32C(batch[CrcStart..header.TotalLength]) == header.Crc;

    /// <summary>Decodes the records of a batch whose checksum has already been verified.</summary>
    public static List<LogRecord> DecodeRecords(in BatchHeader header, ReadOnlySpan<byte> batch)
    {
        var reader = new VarReader(batch[HeaderSize..header.TotalLength]);
        var records = new List<LogRecord>(header.RecordCount);
        for (var i = 0; i < header.RecordCount; i++)
        {
            var delta = reader.ReadInt();
            var key = reader.ReadBytes();
            var value = reader.ReadBytes();
            var headerCount = reader.ReadInt();
            RecordHeader[] headers = headerCount == 0 ? [] : new RecordHeader[headerCount];
            for (var h = 0; h < headerCount; h++)
                headers[h] = new RecordHeader(reader.ReadString(), reader.ReadString());
            records.Add(new LogRecord(header.BaseOffset + delta, header.TimestampMs, key, value, headers));
        }

        return records;
    }

    public static uint Crc32C(ReadOnlySpan<byte> data)
    {
        var crc = ~0u;
        while (data.Length >= 8)
        {
            crc = BitOperations.Crc32C(crc, BinaryPrimitives.ReadUInt64LittleEndian(data));
            data = data[8..];
        }

        foreach (var b in data) crc = BitOperations.Crc32C(crc, b);
        return ~crc;
    }

    private static byte[] Write(
        (int Delta, byte[]? Key, byte[]? Value, IReadOnlyList<RecordHeader>? Headers)[] items,
        int lastDelta,
        long producerId,
        int baseSequence)
    {
        var buffer = new ArrayBufferWriter<byte>(HeaderSize + items.Length * 64);
        buffer.GetSpan(HeaderSize)[..HeaderSize].Clear();
        buffer.Advance(HeaderSize);
        foreach (var (delta, key, value, headers) in items)
        {
            WriteVarint(buffer, (uint)delta);
            WriteBytes(buffer, key);
            WriteBytes(buffer, value);
            WriteVarint(buffer, (uint)(headers?.Count ?? 0));
            foreach (var h in headers ?? [])
            {
                WriteBytes(buffer, Encoding.UTF8.GetBytes(h.Name));
                WriteBytes(buffer, Encoding.UTF8.GetBytes(h.Value));
            }
        }

        var bytes = buffer.WrittenSpan.ToArray();
        if (bytes.Length > MaxBatchBytes)
            throw new ArgumentException($"Batch of {bytes.Length} bytes exceeds the {MaxBatchBytes} byte limit.");
        BinaryPrimitives.WriteInt32LittleEndian(bytes, bytes.Length - 4);
        bytes[8] = Magic;
        BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(18), lastDelta);
        BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(30), producerId);
        BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(38), baseSequence);
        BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(42), items.Length);
        return bytes;
    }

    /// <summary>Length is stored plus one so that zero can mean null, distinct from empty.</summary>
    private static void WriteBytes(ArrayBufferWriter<byte> buffer, byte[]? data)
    {
        WriteVarint(buffer, data is null ? 0 : (uint)data.Length + 1);
        if (data is not null) buffer.Write(data);
    }

    private static void WriteVarint(ArrayBufferWriter<byte> buffer, uint value)
    {
        var span = buffer.GetSpan(5);
        var n = 0;
        while (value >= 0x80)
        {
            span[n++] = (byte)(value | 0x80);
            value >>= 7;
        }

        span[n++] = (byte)value;
        buffer.Advance(n);
    }

    private ref struct VarReader(ReadOnlySpan<byte> data)
    {
        private ReadOnlySpan<byte> _rest = data;

        public int ReadInt()
        {
            uint result = 0;
            for (var shift = 0; shift < 35; shift += 7)
            {
                if (_rest.IsEmpty) break;
                var b = _rest[0];
                _rest = _rest[1..];
                result |= (uint)(b & 0x7F) << shift;
                if ((b & 0x80) == 0) return checked((int)result);
            }

            throw new CorruptLogException("Malformed varint inside a batch.");
        }

        public byte[]? ReadBytes()
        {
            var length = ReadInt() - 1;
            if (length < 0) return null;
            if (length > _rest.Length) throw new CorruptLogException("Field runs past the end of its batch.");
            var bytes = _rest[..length].ToArray();
            _rest = _rest[length..];
            return bytes;
        }

        public string ReadString() => Encoding.UTF8.GetString(ReadBytes() ?? []);
    }
}
