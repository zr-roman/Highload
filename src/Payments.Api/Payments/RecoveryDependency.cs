namespace Payments.Api.Payments;

/// <summary>
/// The two queues of PaymentRecovery inside pending_payments, by the service the next step of a payment needs. When one
/// service is down, only its queue waits.
/// </summary>
public enum RecoveryDependency
{
    /// <summary>'created', whose decision the bank knows, and 'voided' whose void the bank has not confirmed.</summary>
    Bank,

    /// <summary>'authorized', which waits for a decision of the antifraud.</summary>
    Antifraud,
}
