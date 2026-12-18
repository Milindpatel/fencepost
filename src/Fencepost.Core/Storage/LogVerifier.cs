namespace Fencepost.Core.Storage;

public sealed record SegmentReport(string File, long Bytes, long Batches, long Records, long ValidBytes, string? Problem);

/// <summary>Read-only check of every byte on disk, for use while the broker is stopped.</summary>
public static class LogVerifier
{
    public static IEnumerable<SegmentReport> Verify(string directory)
    {
        var files = Directory.GetFiles(directory, "*.log").Order(StringComparer.Ordinal).ToArray();
        long expected = 0;
        foreach (var file in files)
        {
            var baseOffset = long.Parse(Path.GetFileNameWithoutExtension(file));
            using var stream = File.OpenRead(file);
            long batches = 0, records = 0, position = 0;
            var problem = baseOffset < expected ? $"overlaps the previous segment (expected offset >= {expected})" : null;
            expected = Math.Max(expected, baseOffset);
            var head = new byte[BatchCodec.HeaderSize];
            while (problem is null && position < stream.Length)
            {
                stream.Position = position;
                if (stream.ReadAtLeast(head, head.Length, throwOnEndOfStream: false) < head.Length
                    || !BatchCodec.TryReadHeader(head, out var header)
                    || position + header.TotalLength > stream.Length)
                {
                    problem = $"unreadable or truncated batch at byte {position}";
                    break;
                }

                var batch = new byte[header.TotalLength];
                stream.Position = position;
                stream.ReadExactly(batch);
                if (!BatchCodec.HasValidChecksum(header, batch)) problem = $"checksum mismatch at byte {position}";
                else if (header.BaseOffset < expected) problem = $"offset went backwards at byte {position}";
                if (problem is not null) break;
                batches++;
                records += header.RecordCount;
                expected = header.LastOffset + 1;
                position += header.TotalLength;
            }

            // The newest segment may legitimately end in a torn write: the next start removes it.
            if (problem is not null && file == files[^1]) problem += " (newest segment: recovered on next start)";
            yield return new SegmentReport(file, stream.Length, batches, records, position, problem);
        }
    }
}
