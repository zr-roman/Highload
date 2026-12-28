using System.Diagnostics;

namespace Ledger.Service.Telemetry;

/// <summary>The service's own spans. The name matches AddSource(serviceName) in Platform, otherwise they are not exported.</summary>
public static class LedgerTelemetry
{
    public static readonly ActivitySource ActivitySource = new("ledger-service");
}
