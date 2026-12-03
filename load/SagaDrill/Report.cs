using System.Globalization;
using System.Text;

namespace SagaDrill;

/// <summary>report.md: the checks, then each phase: its load, what Prometheus and the database said.</summary>
public static class Report
{
    // The style of the docs: a decimal comma, thousands split by a space.
    private static readonly NumberFormatInfo Numbers = new() { NumberDecimalSeparator = ",", NumberGroupSeparator = " " };

    public static string Markdown(
        DrillOptions options, string route, PreflightResult preflight, IReadOnlyList<PhaseRun> phases,
        string? commit, bool dirty, DateTimeOffset started)
    {
        var text = new StringBuilder();
        text.Append(options.Only == Part.Preflight ? "# Учения саги: предпроверка\n\n" : "# Учения саги\n\n");
        text.Append(CultureInfo.InvariantCulture, $"{started:dd.MM.yyyy HH:mm}. ");
        text.Append(commit is null ? "Коммит неизвестен. " : $"Коммит `{commit}`{(dirty ? " и незакоммиченные изменения" : "")}. ");
        text.Append(CultureInfo.InvariantCulture, $"Prometheus — {route}.\n\n");

        text.Append("## Проверки\n\n");
        Checks(text, "Предпроверка", preflight.Checks);
        foreach (var phase in phases)
        {
            if (phase.NotRun is { } why)
                text.Append(CultureInfo.InvariantCulture, $"{phase.Title} не запускалась: {why}.\n\n");
            else
                Checks(text, phase.Title, phase.Checks);
        }

        text.Append("## Предпроверка\n\n");
        Preflight(text, options, preflight);
        foreach (var phase in phases)
        {
            if (phase.Result is DenyResult deny)
                Deny(text, options, deny);
            else if (phase.Result is OutageResult outage)
                Outage(text, options, outage);
            else if (phase.Result is RedisResult redis)
                Redis(text, options, redis);
            else if (phase.Result is KillResult kill)
                Kill(text, options, kill);
        }
        return text.ToString();
    }

    private static void Checks(StringBuilder text, string title, IReadOnlyList<Check> checks)
    {
        text.Append(CultureInfo.InvariantCulture, $"{title}:\n\n");

        foreach (var check in checks)
            text.Append(CultureInfo.InvariantCulture, $"- {(check.Ok ? "✓" : "✗")} **{check.Name}**: {check.Detail}\n");

        text.Append('\n');
    }

    private static void Deny(StringBuilder text, DrillOptions options, DenyResult deny)
    {
        var c = deny.Counts;
        text.Append("## Фаза «отказы»\n\n");
        text.Append($"{options.Rate} платежей в секунду, {options.DenySeconds} с, обычная смесь k6. Продавец {DenyPhase.HotMerchant} получает " +
            "около 10 % платежей — больше, чем правило частоты пропускает обычному продавцу (100 в минуту), — и его лишние платежи " +
            "антифрод отклоняет. Фаза начинается, когда платежи прогрева уже завершились; метрики — разница счётчиков до и после.\n\n");
        text.Append(CultureInfo.InvariantCulture, $"k6: запросов {N(deny.K6.Requests)}, ошибок {N(deny.K6.Failed)}, пропущенных итераций {N(deny.K6.Dropped)}, " +
            $"медиана {Ms(deny.K6.Median)}, p99 {Ms(deny.K6.P99)}.\n\n");
        text.Append("| | |\n|---|---|\n");
        text.Append(CultureInfo.InvariantCulture, $"| Платежи фазы в базе | {string.Join(", ", deny.Statuses.OrderByDescending(s => s.Value).Select(s => $"`{s.Key}` — {N(s.Value)}"))} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Решения антифрода | разрешил {N(c.Allow)}, отказал {N(c.Deny)}, нет решения {N(c.Unknown)} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Отмены | после отказа: void {N(c.VoidedOnDeny)}, void ответил 404 — {N(c.VoidNotFound)}, 409 — {N(c.VoidConflict)}; " +
            $"банк уже отменил — {N(c.BankVoided)} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Без проверки (fail open) | {N(c.FailOpen)} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Отменённые по продавцам | {(deny.VoidedByMerchant.Count == 0 ? "—" : string.Join(", ", deny.VoidedByMerchant.Select(m => $"{m.Merchant} — {N(m.Voided)}")))} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Все платежи завершены | {(deny.Settled is { } s ? $"через {s.TotalSeconds:0} с после нагрузки" : $"нет, и через {options.SettleSeconds} с")} |\n\n");
    }

    private static void Outage(StringBuilder text, DrillOptions options, OutageResult outage)
    {
        var c = outage.Counts;
        var times = outage.Times;
        double From(double moment) => moment - times.Stop;

        text.Append("## Фаза «антифрод лежит»\n\n");
        text.Append($"{options.Rate} платежей в секунду, обычная смесь k6, {options.BeforeSeconds + options.DownSeconds + options.AfterSeconds} с. " +
            $"Через {options.BeforeSeconds} с антифрод остановлен — `kubectl scale deployment/antifraud --replicas=0`, авто-синхронизация " +
            $"Argo CD на это время выключена, — через {options.DownSeconds} с возвращён. Платёж меньше {OutagePhase.Roubles(outage.FailOpenBelow)} " +
            "без решения антифрода проводится без проверки (fail open, только в запросе), остальные ждут его в `authorized`, и " +
            "восстановление проверяет их снова, когда антифрод вернулся. Время — от остановки, по часам кластера; Prometheus " +
            $"вычисляет правила раз в {Value(outage.Interval)} с. Метрики — разница счётчиков до и после фазы.\n\n");
        text.Append(CultureInfo.InvariantCulture, $"k6: запросов {N(outage.K6.Requests)}, ошибок {N(outage.K6.Failed)}, пропущенных итераций {N(outage.K6.Dropped)}, " +
            $"медиана {Ms(outage.K6.Median)}, p99 {Ms(outage.K6.P99)}.\n\n");

        text.Append("| Событие | Время |\n|---|---|\n");
        text.Append(CultureInfo.InvariantCulture, $"| Нагрузка началась | {OutagePhase.At(From(times.LoadStart))} |\n");
        text.Append("| Антифрод остановлен | 0 с |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Антифрод возвращён | {OutagePhase.At(From(times.Back))} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Реплики антифрода готовы | {(times.Ready is { } ready ? OutagePhase.At(From(ready)) : "не дождались")} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Нагрузка закончилась | {OutagePhase.At(From(times.LoadEnd))} |\n\n");

        text.Append("Алерты — по сэмплам `ALERTS`: первое вычисление в pending, первое в firing; погас — на вычислении после последнего в firing.\n\n");
        text.Append("| Алерт | Pending | Firing | Погас |\n|---|---|---|---|\n");

        foreach (var alert in outage.Alerts)
            text.Append(CultureInfo.InvariantCulture, $"| `{alert.Name}` | {At(alert.Pending)} | {At(alert.Firing)} | {(alert.FiringAtEnd ? "горит" : At(alert.Resolved))} |\n");
        
        text.Append('\n');

        var large = outage.Large;
        text.Append("| | |\n|---|---|\n");
        text.Append(CultureInfo.InvariantCulture, $"| Платежи фазы в базе | {string.Join(", ", outage.Statuses.OrderByDescending(s => s.Value).Select(s => $"`{s.Key}` — {N(s.Value)}"))} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Решения антифрода | разрешил {N(c.Allow)}, отказал {N(c.Deny)}; нет решения: в запросе {N(c.UnknownInRequest)}, " +
            $"в восстановлении {N(c.UnknownInRecovery)} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Без проверки (fail open) | {N(c.FailOpen)} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Ждали антифрод в `authorized` | {N(c.WaitedInRequest)} платежей; восстановление застало антифрод молчащим {N(c.WaitedInRecovery)} раз |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Отмены | после отказа: void {N(c.VoidedOnDeny)}, void ответил 404 — {N(c.VoidNotFound)}, 409 — {N(c.VoidConflict)}; " +
            $"банк уже отменил — {N(c.BankVoided)} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Платежи от {OutagePhase.Roubles(outage.FailOpenBelow)}, созданные пока антифрод лежал (с +{OutagePhase.ShutDown.TotalSeconds:0} с: до того его поды ещё завершались) | " +
            $"{N(large.Made)}: проведены после его возвращения — {N(large.Captured - large.CapturedBeforeBack)}, отменены — {N(large.Voided)}, " +
            $"банк отклонил — {N(large.Declined)}, в работе — {N(large.InProgress)}, проведены до возвращения — {N(large.CapturedBeforeBack)} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Дольше всех ждал в `authorized` | {(outage.LongestWait is var (seconds, at) ? $"{N(seconds)} с, в {OutagePhase.At(at)}" : "—")} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Самый старый платёж, созданный до остановки и переждавший аварию | " +
            $"{(outage.Carried is { } carried ? $"создан в {OutagePhase.At(carried)}" : "такого не было")} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Все платежи завершены | {(outage.Settled is { } s ? $"через {s.TotalSeconds:0} с после нагрузки" : $"нет, и через {options.SettleSeconds} с")} |\n\n");

        Drain(text, outage);
    }

    private static void Redis(StringBuilder text, DrillOptions options, RedisResult redis)
    {
        var c = redis.Counts;
        var times = redis.Times;

        double From(double moment) => moment - times.Stop;

        text.Append("## Фаза «Redis лежит»\n\n");
        text.Append($"{options.Rate} платежей в секунду, обычная смесь k6, {options.BeforeSeconds + options.RedisDownSeconds + options.AfterSeconds} с. " +
            $"Через {options.BeforeSeconds} с все {redis.Replicas} копии Redis остановлены вместе с Sentinel — `kubectl scale statefulset/redis --replicas=0`, " +
            $"авто-синхронизация Argo CD на это время выключена, — через {options.RedisDownSeconds} с возвращены. Лимитер Payments.Api без Redis " +
            "переходит на локальный лимит пода, антифрод отвечает 503: платёж меньше " +
            $"{OutagePhase.Roubles(redis.FailOpenBelow)} проводится без проверки, остальные ждут в `authorized`. Время — от остановки, по часам " +
            "кластера. Метрики — разница счётчиков до и после фазы.\n\n");
        text.Append(CultureInfo.InvariantCulture, $"k6: запросов {N(redis.K6.Requests)}, ошибок {N(redis.K6.Failed)}, пропущенных итераций {N(redis.K6.Dropped)}, " +
            $"медиана {Ms(redis.K6.Median)}, p99 {Ms(redis.K6.P99)}.\n\n");

        text.Append("| Событие | Время |\n|---|---|\n");
        text.Append(CultureInfo.InvariantCulture, $"| Нагрузка началась | {OutagePhase.At(From(times.LoadStart))} |\n");
        text.Append("| Redis остановлен | 0 с |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Redis возвращён | {OutagePhase.At(From(times.Back))} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Копии Redis готовы | {(times.Ready is { } ready ? OutagePhase.At(From(ready)) : "не дождались")} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Нагрузка закончилась | {OutagePhase.At(From(times.LoadEnd))} |\n\n");

        var large = redis.Large;
        text.Append("| | |\n|---|---|\n");
        text.Append(CultureInfo.InvariantCulture, $"| Платежи фазы в базе | {string.Join(", ", redis.Statuses.OrderByDescending(s => s.Value).Select(s => $"`{s.Key}` — {N(s.Value)}"))} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Создано, пока Redis не было (с +{OutagePhase.ShutDown.TotalSeconds:0} с) | {N(redis.MadeWhileDown)} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Решения антифрода | разрешил {N(c.Allow)}, отказал {N(c.Deny)}; нет решения: в запросе {N(c.UnknownInRequest)}, " +
            $"в восстановлении {N(c.UnknownInRecovery)} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Без проверки (fail open) | {N(c.FailOpen)} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Ждали антифрод в `authorized` | {N(c.WaitedInRequest)} платежей; восстановление застало антифрод молчащим {N(c.WaitedInRecovery)} раз |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Отмены | после отказа: void {N(c.VoidedOnDeny)}, void ответил 404 — {N(c.VoidNotFound)}, 409 — {N(c.VoidConflict)}; " +
            $"банк уже отменил — {N(c.BankVoided)} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Платежи от {OutagePhase.Roubles(redis.FailOpenBelow)}, созданные без Redis | " +
            $"{N(large.Made)}: проведены после его возвращения — {N(large.Captured - large.CapturedBeforeBack)}, отменены — {N(large.Voided)}, " +
            $"банк отклонил — {N(large.Declined)}, в работе — {N(large.InProgress)}, проведены до возвращения — {N(large.CapturedBeforeBack)} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Все платежи завершены | {(redis.Settled is { } s ? $"через {s.TotalSeconds:0} с после нагрузки" : $"нет, и через {options.SettleSeconds} с")} |\n\n");
    }

    private static void Kill(StringBuilder text, DrillOptions options, KillResult kill)
    {
        var times = kill.Times;
        var p = kill.Payments;
        double From(double moment) => moment - times.Killed;

        text.Append("## Фаза «всё отклоняется, Payments.Api убит»\n\n");
        text.Append($"{options.Rate} платежей в секунду, обычная смесь k6, {options.KillLoadSeconds} с. Антифроду задан `ANTIFRAUD_VELOCITY_LIMIT=0` " +
            "(`kubectl set env`, авто-синхронизация Argo CD на это время выключена): он отклоняет каждый платёж, и каждый одобренный банком " +
            $"должен быть отменён. Через {options.KillLoadSeconds / 2} с все {kill.ApiReplicas} пода Payments.Api убиты разом, без grace period " +
            "(`kubectl delete pod --grace-period=0 --force`): саги, которые они вели, обрываются на любом шаге, и брошенные платежи доводит " +
            "восстановление. Счётчики убитых подов теряются вместе с ними, поэтому фаза судит по базе и банку, а не по метрикам. " +
            "Время — от убийства, по часам кластера.\n\n");
        text.Append(CultureInfo.InvariantCulture, $"k6: запросов {N(kill.K6.Requests)}, ошибок {N(kill.K6.Failed)}, пропущенных итераций {N(kill.K6.Dropped)}, " +
            $"медиана {Ms(kill.K6.Median)}, p99 {Ms(kill.K6.P99)}. Ошибки — запросы, оборванные убийством, и ответы Traefik, пока новых подов не было.\n\n");

        text.Append("| Событие | Время |\n|---|---|\n");
        text.Append(CultureInfo.InvariantCulture, $"| Нагрузка началась | {OutagePhase.At(From(times.LoadStart))} |\n");
        text.Append("| Поды Payments.Api убиты | 0 с |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Новые поды готовы | {(times.ApiReady is { } ready ? OutagePhase.At(From(ready)) : "не дождались")} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Нагрузка закончилась | {OutagePhase.At(From(times.LoadEnd))} |\n\n");

        text.Append("| | |\n|---|---|\n");
        text.Append(CultureInfo.InvariantCulture, $"| Платежи фазы в базе | {string.Join(", ", kill.Statuses.OrderByDescending(s => s.Value).Select(s => $"`{s.Key}` — {N(s.Value)}"))} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Проведены | от {OutagePhase.Roubles(kill.FailOpenBelow)} — {N(p.CapturedLarge)}, мельче без проверки — {N(p.CapturedSmall)} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Отменены | {N(p.Voided)}, из них восстановлением (через {OutagePhase.Recovery("StaleAfter").TotalSeconds:0} с и позже после создания) — " +
            $"{N(p.VoidedByRecovery)}; `payments.voided` восстановления по счётчикам — {Whole(kill.RecoveryVoided)} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Банк о случайных отменённых | {(kill.Bank is { } bank ? $"спрошено {N(bank.Asked)}: {string.Join(", ", bank.ByStatus.OrderByDescending(s => s.Value).Select(s => $"`{s.Key}` — {N(s.Value)}"))}" : "не спрашивали: отменённых нет")} |\n");
        text.Append(CultureInfo.InvariantCulture, $"| Все платежи завершены | {(kill.Settled is { } s ? $"через {s.TotalSeconds:0} с после нагрузки" : $"нет, и через {options.SettleSeconds} с")} |\n\n");
    }

    private static void Drain(StringBuilder text, OutageResult outage)
    {
        text.Append("### Как восстановление разобрало очередь\n\n");

        if (outage.Drain is not { } drain)
        {
            text.Append("Prometheus не дал рядов восстановления за время после возвращения антифрода.\n\n");
            return;
        }

        var ready = outage.Times.Ready is { } r ? OutagePhase.At(r - outage.Times.Stop) : "—";
        text.Append($"Проверок восстановления без решения: пока антифрод лежал — {Approx(drain.UnknownWhileDown)}, после возвращения — " +
            $"{Approx(drain.UnknownAfter)} (`increase`, оценка). Реплики антифрода готовы в {ready}; ни одного платежа в `authorized` старше " +
            $"минуты — {(drain.Drained is { } d ? OutagePhase.At(d) : "не было до конца фазы")}. Восстановление останавливает проход " +
            "и ждёт 10 с, пока разомкнут circuit breaker антифрода; проверка без решения в остальное время задерживает только свой " +
            "платёж. Если тормозят паузы, решения идут пачками с провалами по 10 с; если свой темп восстановления — ровно.\n\n");
        text.Append("| Время | Решений восстановления в секунду | Без решения в секунду | Старейший в `authorized`, с | Антифрод p50 / p99, мс |\n");
        text.Append("|---|---|---|---|---|\n");

        foreach (var (at, decisions, unknown, oldest, p50, p99) in drain.Points)
            text.Append(CultureInfo.InvariantCulture, $"| {OutagePhase.At(at)} | {Value(decisions)} | {Value(unknown)} | {Whole(oldest)} | {Whole(p50)} / {Whole(p99)} |\n");

        text.Append('\n');
    }

    private static string Approx(double? value) => value is { } v ? $"около {N(v)}" : "нет данных";

    private static string Whole(double value) => double.IsNaN(value) ? "—" : N(value);

    private static string At(double? seconds) => seconds is { } value ? OutagePhase.At(value) : "—";

    private static void Preflight(StringBuilder text, DrillOptions options, PreflightResult preflight)
    {
        text.Append("### Прогрев\n\n");
        if (preflight.Warmup is not { } k6)
            text.Append("Не было: стенд не готов к учениям, см. проверки.\n\n");
        else
            text.Append($"k6, {options.Rate} платежей в секунду, {options.WarmupSeconds} с: запросов {N(k6.Requests)}, " +
                $"ошибок {N(k6.Failed)}, пропущенных итераций {N(k6.Dropped)}, медиана {Ms(k6.Median)}, p99 {Ms(k6.P99)}. " +
                (preflight.PaymentsApi is { } api
                    ? $"В конце прогрева готовы {api.Ready} из {api.Desired} подов Payments.Api: HPA добавляет их под нагрузкой.\n\n"
                    : "Сколько подов было у Payments.Api в конце прогрева, прочитать не удалось.\n\n"));

        if (preflight.Queries.Count > 0)
        {
            text.Append("### Запросы\n\n");
            text.Append("Запрос панели — как его отправляет Grafana, `$__rate_interval` = `1m`. Запрос алерта — его выражение без порога: " +
                "целиком у него нет серий, пока алерт не сработал.\n\n");
            text.Append("| | Что | Серий | Значения | Запрос |\n|---|---|---|---|---|\n");

            foreach (var query in preflight.Queries)
                text.Append(CultureInfo.InvariantCulture, $"| {(query.Ok ? "✓" : "✗")} | {Cell(query.What)} | {query.Result.Series.Count} | {Cell(Values(query))} | `{Cell(query.Expression)}` |\n");

            text.Append('\n');
        }
    }

    // Up to four series, each with the labels that tell it from the others: "0,8 (path=request); 0 (path=recovery)".
    private static string Values(QueryCheck query)
    {
        if (query.Result.Error is { } error)
            return error;

        if (query.Result.Series.Count == 0)
            return query.Found is { } found ? $"— ({found})" : "—";

        var shown = query.Result.Series.Take(4).Select(s =>
        {
            var labels = string.Join(", ", s.Labels.Where(l => l.Key != "__name__").Select(l => $"{l.Key}={l.Value}"));
            return labels.Length > 0 ? $"{Value(s.Value)} ({labels})" : Value(s.Value);
        });

        var values = string.Join("; ", shown) + (query.Result.Series.Count > 4 ? "; …" : "");
        return query.Threshold is { } threshold ? $"{values}, порог {threshold}" : values;
    }

    private static string Value(double value) =>
        double.IsNaN(value) ? "NaN" : double.IsInfinity(value) ? (value > 0 ? "+Inf" : "-Inf") : value.ToString("0.###", Numbers);

    private static string Cell(string text) => text.Replace("|", "\\|").Replace("\n", " ");

    private static string N(long value) => value.ToString("N0", Numbers);

    private static string N(double value) => N((long)Math.Round(value));

    private static string Ms(double value) => double.IsNaN(value) ? "—" : $"{value.ToString("0", Numbers)} мс";
}
