using System.Diagnostics;
using System.Runtime.InteropServices;

namespace Matrix;

/// <summary>One process in a snapshot: Used is the processor time it has taken since its start, user and kernel.</summary>
public readonly record struct ProcessTimes(long Id, long Started, string Name, TimeSpan Used);

/// <summary>
/// The processor time of every process of the laptop between a start and a later moment, by process name. One snapshot
/// of all processes a second, not one at each end: a backend or an autovacuum worker of Postgres that starts and exits
/// in between is counted too, up to its last snapshot. A process is its id and start time: Windows reuses ids.
/// </summary>
public sealed class ProcessorMeter : IDisposable
{
    // Process 0 of Windows, the System Idle Process: its "processor time" is what all processors spent idle.
    private const long IdleProcess = 0;

    private readonly Func<IReadOnlyList<ProcessTimes>> snapshot;
    private readonly Stopwatch watch;
    private readonly Dictionary<(long Id, long Started), TimeSpan> before;
    private readonly Dictionary<(long Id, long Started), ProcessTimes> last = [];
    private readonly Timer timer;

    public ProcessorMeter(Func<IReadOnlyList<ProcessTimes>> snapshot, TimeSpan period)
    {
        this.snapshot = snapshot;
        before = snapshot().ToDictionary(process => (process.Id, process.Started), process => process.Used);
        watch = Stopwatch.StartNew();
        timer = new Timer(_ => Tick(), null, period, period);
    }

    /// <summary>A meter that runs from now on; null on a system it cannot read, and the report goes without the processor.</summary>
    public static ProcessorMeter? Start() =>
        OperatingSystem.IsWindows() ? new ProcessorMeter(WindowsProcesses.Snapshot, TimeSpan.FromSeconds(1)) : null;

    /// <summary>What the processes have used from the start to now.</summary>
    public ProcessorUsage Read()
    {
        lock (last)
        {
            foreach (var process in snapshot())
                last[(process.Id, process.Started)] = process;

            var length = watch.Elapsed;

            // A process that was not there at the start has used all its time since.
            var used = last
                .Select(process => (process.Key.Id, process.Value.Name, Seconds: (process.Value.Used - before.GetValueOrDefault(process.Key)).TotalSeconds))
                .ToList();

            var idle = used.Where(process => process.Id == IdleProcess).Sum(process => process.Seconds);

            return new ProcessorUsage(
                length,
                used.Where(process => process.Id != IdleProcess)
                    .GroupBy(process => process.Name, StringComparer.OrdinalIgnoreCase)
                    .ToDictionary(processes => processes.Key, processes => processes.Sum(process => process.Seconds), StringComparer.OrdinalIgnoreCase),
                Busy: 1 - idle / (length.TotalSeconds * Environment.ProcessorCount));
        }
    }

    public void Dispose() => timer.Dispose();

    // An exception out of a timer ends the process, and with it hours of the matrix. The next snapshot makes up for a
    // failed one: the times in it are totals.
    private void Tick()
    {
        try
        {
            Read();
        }
        catch (MatrixException e)
        {
            Console.WriteLine($"  Processor sample failed: {e.Message}");
        }
    }
}

/// <summary>Processor seconds by process name over <paramref name="Length"/>; Busy is the share of all logical processors in use.</summary>
public sealed record ProcessorUsage(TimeSpan Length, IReadOnlyDictionary<string, double> Seconds, double Busy);

/// <summary>
/// The processes of Windows with their times, by one call of NtQuerySystemInformation, as Task Manager reads them.
/// Not Process.TotalProcessorTime: it opens a handle to each process, and Windows refuses one to Postgres, which runs
/// as a service under another account, unless the matrix runs as administrator.
/// </summary>
internal static class WindowsProcesses
{
    private const int SystemProcessInformation = 5;
    private const int InfoLengthMismatch = unchecked((int)0xC0000004);

    // Offsets in SYSTEM_PROCESS_INFORMATION of 64-bit Windows.
    private const int CreateTime = 32, UserTime = 40, KernelTime = 48, NameLength = 56, NameBuffer = 64, ProcessId = 80;

    // Grown when the processes do not fit; the calls are one at a time, under the lock of the meter that makes them.
    private static int size = 1 << 20;

    public static IReadOnlyList<ProcessTimes> Snapshot()
    {
        while (true)
        {
            var length = Volatile.Read(ref size);
            var buffer = Marshal.AllocHGlobal(length);
            try
            {
                var status = NtQuerySystemInformation(SystemProcessInformation, buffer, length, out var needed);
                if (status == InfoLengthMismatch)
                {
                    // With room to spare: processes may start before the next call.
                    Volatile.Write(ref size, Math.Max(length, needed) + (1 << 18));
                    continue;
                }

                if (status != 0)
                    throw new MatrixException($"Windows did not tell the processor time of the processes: NTSTATUS 0x{status:X8}");

                return Read(buffer);
            }
            finally
            {
                Marshal.FreeHGlobal(buffer);
            }
        }
    }

    private static List<ProcessTimes> Read(IntPtr entry)
    {
        var processes = new List<ProcessTimes>();
        while (true)
        {
            var name = Marshal.ReadIntPtr(entry, NameBuffer);
            processes.Add(new ProcessTimes(
                Marshal.ReadInt64(entry, ProcessId),
                Marshal.ReadInt64(entry, CreateTime),
                name == IntPtr.Zero ? "Idle" : Marshal.PtrToStringUni(name, (ushort)Marshal.ReadInt16(entry, NameLength) / sizeof(char)),
                // Both are in units of 100 ns, as the ticks of a TimeSpan.
                TimeSpan.FromTicks(Marshal.ReadInt64(entry, UserTime) + Marshal.ReadInt64(entry, KernelTime))));

            var next = Marshal.ReadInt32(entry); // the offset of the next entry from this one, 0 in the last
            if (next == 0)
                return processes;

            entry += next;
        }
    }

    [DllImport("ntdll.dll")]
    private static extern int NtQuerySystemInformation(int informationClass, IntPtr information, int length, out int returnLength);
}
