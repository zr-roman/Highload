using System.Globalization;

namespace Platform;

/// <summary>
/// How long a --verify of a service waits for its consumer before what is still absent counts as lost: a whole number of
/// seconds from an environment variable.
/// </summary>
/// <remarks>
/// Read before the verification starts. The wait itself comes last, after a walk over both databases and only if
/// something is absent, so a value that cannot be used would otherwise fail the run at its end, or not be noticed at all.
/// </remarks>
public static class SettleTime
{
    public const int DefaultSeconds = 30;

    /// <summary>A consumer that is an hour behind is an incident to look into, not a delay to wait out.</summary>
    public const int LongestSeconds = 3600;

    public static TimeSpan FromEnvironment(string variable) => Parse(variable, Environment.GetEnvironmentVariable(variable));

    /// <summary>Not set or empty: the default. A typo is an error and not the default, or nobody would notice it.</summary>
    public static TimeSpan Parse(string variable, string? value)
    {
        if (string.IsNullOrEmpty(value))
            return TimeSpan.FromSeconds(DefaultSeconds);

        // Digits alone: no sign, no spaces, no separators.
        if (!int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var seconds) || seconds > LongestSeconds)
            throw new InvalidOperationException($"{variable} must be a whole number of seconds from 0 to {LongestSeconds}, not '{value}'.");

        return TimeSpan.FromSeconds(seconds);
    }
}
