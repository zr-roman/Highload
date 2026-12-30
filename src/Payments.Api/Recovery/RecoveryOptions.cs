namespace Payments.Api.Recovery;

public sealed class RecoveryOptions
{
    /// <summary>Target of the recovery drill. The application binds this only in the RecoveryDrill environment.</summary>
    public Guid? DrillPaymentId { get; set; }

    /// <summary>Disable injected failures outside the explicitly selected drill environment.</summary>
    public void RestrictDrill(string environmentName)
    {
        if (!string.Equals(environmentName, "RecoveryDrill", StringComparison.OrdinalIgnoreCase))
            DrillPaymentId = null;
    }

    /// <summary>Пауза между проходами, когда батч пришёл неполным (зависших платежей больше нет).
    /// Полный батч → следующий берётся сразу.</summary>
    public TimeSpan Interval { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>Сколько платёж должен пролежать в очереди, чтобы его взяло восстановление.
    /// Должен быть больше двух самых долгих саг запроса (авторизация, проверка антифрода и void, каждый вызов —
    /// до общего таймаута своего конвейера), иначе восстановление перехватит платёж, по которому эндпоинт ещё
    /// ждёт ответ или делает отмену.</summary>
    public TimeSpan StaleAfter { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Сколько зависших платежей брать из базы за один запрос. У каждой из трёх очередей (решения
    /// банка, void и антифрод) запрос свой.</summary>
    public int BatchSize { get; set; } = 100;

    /// <summary>Сколько платежей одной очереди восстанавливаются одновременно; очередей три, всего втрое больше.
    /// Небольшое, потому что восстановление делит с платежами тот же rate limiter и circuit breaker.</summary>
    public int MaxParallelism { get; set; } = 8;
}
