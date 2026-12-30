namespace Payments.Api.Payments;

/// <summary>
/// The three queues of PaymentRecovery inside pending_payments, by what the next step of a payment depends on. When one
/// service is down, only the payments that need it wait.
/// </summary>
public enum RecoveryDependency
{
    /// <summary>'created', whose decision the bank knows. Every lookup goes through the shared pipeline of the bank.</summary>
    Bank,

    /// <summary>
    /// 'voided', whose void the bank has not confirmed. Apart from the lookups: a void goes through the pipeline of the
    /// merchant (BankPipeline), so the void of a large merchant can get through while the shared circuit is open.
    /// </summary>
    BankVoid,

    /// <summary>'authorized', which waits for a decision of the antifraud.</summary>
    Antifraud,
}
