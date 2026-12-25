using System.ComponentModel;
using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

namespace Payments.Api.Payments;

/// <summary>
/// The wait of a millisecond or two for a batch to gather. On Windows Task.Delay cannot do it: the timers of .NET go by
/// the system tick there, 15.6 ms, and timeBeginPeriod does not change that (dotnet/dotnet-api-docs#7706). A window of
/// 2 ms would add up to 16 ms to every payment. A high-resolution waitable timer of the system keeps to it.
/// </summary>
internal sealed class BatchWindow : IDisposable
{
    private readonly TimeProvider timeProvider;
    private readonly WaitableTimer? timer;

    /// <param name="longest">The longest wait there will be. Zero: none, and no timer of the system is asked for.</param>
    /// <param name="timeProvider">Anything but the system clock, a fake one in tests, is waited on as it is.</param>
    public BatchWindow(TimeSpan longest, TimeProvider timeProvider)
    {
        this.timeProvider = timeProvider;
        if (longest > TimeSpan.Zero && OperatingSystem.IsWindows() && timeProvider == TimeProvider.System)
            timer = new WaitableTimer();
    }

    /// <summary>One wait at a time. Cancelled, it ends early and does not throw.</summary>
    public async Task WaitAsync(TimeSpan duration, CancellationToken cancellationToken)
    {
        if (duration <= TimeSpan.Zero)
            return;

        if (timer is not null)
            await timer.WaitAsync(duration, cancellationToken);
        else
            await Task.Delay(duration, timeProvider, cancellationToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    public void Dispose() => timer?.Dispose();

    private sealed class WaitableTimer : WaitHandle
    {
        private const uint HighResolution = 0x2;        // CREATE_WAITABLE_TIMER_HIGH_RESOLUTION, Windows 10 1803 and later
        private const uint AllAccess = 0x1F0003;        // TIMER_ALL_ACCESS

        public WaitableTimer()
        {
            var handle = CreateWaitableTimerExW(IntPtr.Zero, IntPtr.Zero, HighResolution, AllAccess);
            if (handle.IsInvalid)
                throw new Win32Exception(Marshal.GetLastPInvokeError(), "No high-resolution timer for InsertBatching:Window; set it to 0");

            SafeWaitHandle = handle;
        }

        public async Task WaitAsync(TimeSpan duration, CancellationToken cancellationToken)
        {
            // Setting the timer also clears a signal that a cancelled wait has left.
            var dueTime = -duration.Ticks;              // negative: from now on, in units of 100 ns, as a tick is
            if (!SetWaitableTimer(SafeWaitHandle, in dueTime, 0, IntPtr.Zero, IntPtr.Zero, false))
                throw new Win32Exception(Marshal.GetLastPInvokeError());

            var due = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var registration = ThreadPool.UnsafeRegisterWaitForSingleObject(
                this, static (state, _) => ((TaskCompletionSource)state!).TrySetResult(), due, Timeout.Infinite, executeOnlyOnce: true);
            await using (cancellationToken.UnsafeRegister(static state => ((TaskCompletionSource)state!).TrySetResult(), due))
                await due.Task;
            registration.Unregister(null);
        }

        [DllImport("kernel32.dll", ExactSpelling = true, SetLastError = true)]
        [DefaultDllImportSearchPaths(DllImportSearchPath.System32)]
        private static extern SafeWaitHandle CreateWaitableTimerExW(IntPtr attributes, IntPtr name, uint flags, uint access);

        [DllImport("kernel32.dll", ExactSpelling = true, SetLastError = true)]
        [DefaultDllImportSearchPaths(DllImportSearchPath.System32)]
        [return: MarshalAs(UnmanagedType.Bool)]
        private static extern bool SetWaitableTimer(
            SafeWaitHandle timer, in long dueTime, int period, IntPtr completion, IntPtr argument, [MarshalAs(UnmanagedType.Bool)] bool resume);
    }
}
