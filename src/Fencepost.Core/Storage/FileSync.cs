using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

namespace Fencepost.Core.Storage;

internal static partial class FileSync
{
    /// <summary>
    /// Makes file creations, renames and deletions in a directory durable. Fsyncing a file does not
    /// persist its directory entry on Linux, and .NET has no API for it, hence the P/Invoke.
    /// </summary>
    public static void Directory(string path)
    {
        if (OperatingSystem.IsWindows()) return;
        var fd = Open(path, 0);
        if (fd < 0) throw new IOException($"Cannot open directory {path} (errno {Marshal.GetLastPInvokeError()}).");
        using var handle = new SafeFileHandle(fd, ownsHandle: true);
        if (Fsync(fd) != 0)
            throw new IOException($"fsync of directory {path} failed (errno {Marshal.GetLastPInvokeError()}).");
    }

    /// <summary>Writes a file so that a crash leaves either the old content or the new, never a mix.</summary>
    public static void WriteAtomically(string path, ReadOnlySpan<byte> content)
    {
        var temp = path + ".tmp";
        using (var handle = File.OpenHandle(temp, FileMode.Create, FileAccess.Write))
        {
            RandomAccess.Write(handle, content, 0);
            RandomAccess.FlushToDisk(handle);
        }

        File.Move(temp, path, overwrite: true);
        Directory(Path.GetDirectoryName(path)!);
    }

    [LibraryImport("libc", EntryPoint = "open", SetLastError = true, StringMarshalling = StringMarshalling.Utf8)]
    private static partial int Open(string path, int flags);

    [LibraryImport("libc", EntryPoint = "fsync", SetLastError = true)]
    private static partial int Fsync(int fd);
}
