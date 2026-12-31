using System.Globalization;
using System.Text;

namespace Matrix;

/// <summary>
/// table.md for docs/load-testing.md: the median of the repeats of every run, every repeat, and the time windows
/// of the repeats for the dashboard. Written anew after each repeat, so a matrix stopped halfway keeps what it measured.
/// </summary>
public sealed class Report(string path, StandInfo stand, StandSettings settings, MatrixOptions options)
{
    // The style of docs/load-testing.md: a decimal comma, thousands split by a space.
    private static readonly NumberFormatInfo Numbers = new() { NumberDecimalSeparator = ",", NumberGroupSeparator = " " };

    private static readonly string[] RunHeaders = ["Платежей/с", "Доля hot", "Лимитер"];

    private readonly DateTimeOffset started = DateTimeOffset.Now;

    public string Path => path;

    /// <summary><paramref name="verification"/> is null while the series goes on.</summary>
    public void Write(IReadOnlyList<RunResult> results, SeriesVerification? verification = null)
    {
        verification ??= SeriesVerification.Pending(options.Fresh);
        var columns = Columns(settings, options);
        var text = new StringBuilder();
        var resets = options.ResetOnClose ?? settings.ResetsOnClose;
        var batches = options.InsertBatching ?? settings.BatchesInserts;
        var transitionBatches = options.TransitionBatching ?? settings.BatchesTransitions;
        var asyncAuthorized = options.AsyncAuthorized ?? settings.AsyncAuthorized;
        var relayPause = options.RelayPauseMs ?? settings.RelayPauseMs;
        var kafkaTrace = options.KafkaTrace ?? settings.TracesEvents;

        text.Append("# Матрица этапа 3\n\n");
        text.Append(Numbers, $"{started:dd.MM.yyyy}, {started:HH:mm}–{DateTimeOffset.Now:HH:mm}. ");
        text.Append(stand.Commit is { } commit ? $"Коммит `{commit}`{(stand.UncommittedChanges ? " и незакоммиченные изменения" : "")}. " : "Коммит неизвестен. ");
        text.Append(Numbers, $"Прогоны: {string.Join(", ", options.SelectedRuns.Select(run => run.Name))}; повторов — {options.Repeats}, по {options.DurationSeconds} с нагрузки; ");
        text.Append(options.WarmupSeconds > 0
            ? string.Create(Numbers, $"прогрев — {options.WarmupSeconds} с после каждого запуска Payments.Api, {K6.WarmUpRate(options.SelectedRuns.First())} платежей в секунду. ")
            : "без прогрева. ");
        text.Append(Numbers, $"Фон снимается {options.BackgroundSeconds} с перед каждым повтором. ");
        text.Append(Numbers, $"Порог посторонних процессов — {options.MaxForeignCores} логического процессора (`--max-foreign-cores`).\n\n");
        text.Append(Numbers, $"Стенд: {stand.Laptop}; {stand.Postgres}; пул соединений Payments.Api — {settings.PoolSize}, ");
        text.Append(resets ? "соединения сбрасываются (`DISCARD ALL`)" : "без сброса соединений (`No Reset On Close=true`)");
        text.Append(options.ResetOnClose is null ? "; " : " — задано параметром `--reset-on-close`; ");
        text.Append(batches ? "платежи вставляются пачками, один `INSERT` на пачку" : "каждый платёж вставляется своим `INSERT`");
        text.Append(options.InsertBatching is null ? "; " : " — задано параметром `--insert-batching`; ");
        text.Append(transitionBatches ? "переходы в `authorized` и `captured` пишутся пачками, одна команда на пачку" : "каждый переход статуса пишется своей командой");
        text.Append(options.TransitionBatching is null ? "; " : " — задано параметром `--transition-batching`; ");
        text.Append(asyncAuthorized ? "переход в `authorized` не ждёт записи на диск (`synchronous_commit = off` на одну команду)" : "все команды ждут записи на диск");
        text.Append(options.AsyncAuthorized is null ? "; " : " — задано параметром `--async-authorized`; ");
        text.Append(relayPause > 0 ? $"relay ждёт {relayPause} мс после каждой отправленной пачки (`Outbox:BusyDelayMs`)" : "relay отправляет пачки без пауз");
        text.Append(options.RelayPauseMs is null ? "; " : " — задано параметром `--relay-pause`; ");
        text.Append(kafkaTrace ? "трейс платежа идёт через Kafka до журнала" : "трейс платежа заканчивается на строке outbox");
        text.Append(options.KafkaTrace is null ? ". " : " — задано параметром `--kafka-trace`. ");
        text.Append(stand.Containers is { } containers ? $"Контейнеры Docker во время серии: {string.Join(", ", containers)}.\n\n" : "Какие контейнеры Docker работали, неизвестно.\n\n");
        text.Append(options.Fresh
            ? "Перед матрицей базы payments и ledger очищены, топики payments.captured и payments.finalized и группа Ledger удалены (`--fresh`).\n\n"
            : "Базы — с прошлых прогонов (без `--fresh`): сколько в журнале платежей, видно в «Окнах повторов».\n\n");
        text.Append("Стенд запущен матрицей: сервисы в Release, выборка трейсов 1 %, метрики раз в секунду; ");
        text.Append(options.BankFailsHot
            ? "эмулятор банка отвечает 500 на каждую авторизацию горячего продавца, остальных обслуживает с настройками по умолчанию (`--bank-fails-hot`). "
            : "эмулятор банка с настройками по умолчанию. ");
        if (options.Outcomes?.Any(outcome => outcome != RunOutcome.Mix) == true)
            text.Append("В прогонах с исходом в названии (`--outcomes`) все платежи заканчиваются им: `captured` — банк не отклоняет ничего, `declined` — отклоняет всё, " +
                "`voided` — одобряет всё, а антифрод всё запрещает. ");
        if (options.Grpc)
            text.Append(Numbers, $"gRPC channels configured: {options.GrpcChannels}. Actual connections are in the diagnostics below.\n\n");
        text.Append(options.Antifraud
            ? $"Антифрод ({(options.Grpc ? "gRPC, порт 5401" : "HTTP, порт 5400")}) — сервис из `src/antifraud-service` в Linux-контейнере рядом с Redis из docker compose, процессов uvicorn — {options.Workers}, " +
              $"на 127.0.0.1 и базе 1 Redis (`--antifraud`). Правило частоты пропускает продавцу без своей квоты {Count(options.Velocity)} платежей в минуту " +
              "(`--antifraud-velocity`): горячий продавец тоже без квоты, и сверх этого его платежи антифрод отклоняет, а сага отменяет. Payments.Api ждёт его с бюджетом стенда в кластере, 150 мс на попытку и 400 мс всего (`deploy/k8s/payments-api.yaml`), а не 50 и 150 из `appsettings.json`; без решения платёж ниже порога fail open " +
              "проводится без проверки, остальные ждут восстановления в `authorized`. "
            : "Антифрод — `FakeAntifraud` в процессе Payments.Api: разрешает каждый платёж. ");
        text.Append(Numbers, $"{K6.Merchants} продавцов, горячий — продавец {K6.HotMerchant}. Лимит продавца — {settings.TokensPerSecond} в секунду, всплеск {settings.Burst}. ");
        if (options.HotQuota > 0)
            text.Append(Numbers, $"Квота горячего продавца — {options.HotQuota} в секунду, всплеск {options.HotBurst} (`--hot-quota`). ");
        text.Append(Numbers, $"{stand.K6Version}. Приоритет процесса Docker — {stand.DockerPriority ?? "не проверен"}.\n\n");
        if (options.Instances > 1)
            text.Append(Numbers, $"Экземпляров Payments.Api — {options.Instances}, k6 шлёт им запросы по очереди. ");
        if (options.RedisPauseSeconds > 0)
            text.Append(Numbers, $"В середине каждого повтора Redis на паузе {options.RedisPauseSeconds} с (`CLIENT PAUSE`): все команды к нему ждут, как у зависшего Redis. ");
        if (options.Ledgers > 1)
            text.Append(Numbers, $"Экземпляров Ledger — {options.Ledgers}, в одной группе: Kafka делит между ними партиции. ");
        if (options.LedgerBatch > 0)
            text.Append(options.LedgerBatch == 1
                ? "Пачка Ledger — один платёж: своя SQL-команда на каждый (`--ledger-batch 1`). "
                : $"Пачка Ledger — не больше {options.LedgerBatch} платежей (`--ledger-batch`). ");
        if (options.PrefillRows > 0)
            text.Append(Numbers, $"До прогрева в `payments` записано {Count(options.PrefillRows)} проведённых платежей суточной давности (`--prefill`). ");
        if (options.StaleIndex is { } staleIndex)
            text.Append(staleIndex
                ? $"Частичный индекс для поиска зависших платежей `{PaymentsTable.StaleIndex}` создан (`--stale-index on`). "
                : $"Частичного индекса для поиска зависших платежей нет (`--stale-index off`). ");
        if (options.Instances > 1 || options.RedisPauseSeconds > 0 || options.Ledgers > 1 || options.LedgerBatch > 0
            || options.PrefillRows > 0 || options.StaleIndex is not null)
            text.Append("\n\n");

        // Runs in the order of the series, not by name: "1000" would come before "750".
        var runs = results.GroupBy(result => result.Run.Name).OrderBy(repeats => repeats.First().Run.Id).ThenBy(repeats => repeats.First().Run.Outcome).ToList();

        if (results.Any(result => !result.Valid))
        {
            text.Append("## Недействительные повторы\n\n");
            text.Append("В медианы и в проверку цены исходов эти повторы не входят, их цифры остались в таблицах по повторам.\n\n");
            Table(text, ["Повтор", "Почему"], results.Where(result => !result.Valid)
                .Select(result => (string[])[result.Label, string.Join("; ", result.Flaws.Select(flaw => flaw.Report))]));
        }

        WriteVerification(text, verification);

        text.Append("## Цена платежа\n\n");
        string[] costHeaders = ["Исходы", "Платежей/с", .. CostColumns.Select(column => column.Header)];
        Table(text, ["Прогон", .. costHeaders], runs.Select(repeats => CostRow(MedianName(repeats), repeats.First().Run, Counted(repeats))));
        WriteOutcomes(text, runs.SelectMany(repeats => repeats));
        text.Append("Те же цифры по повторам:\n\n");
        Table(text, ["Повтор", .. costHeaders], results.Select(result => CostRow(RepeatName(result), result.Run, [result])));
        text.Append("Фон перед повторами, логических процессоров:\n\n");
        Table(text, ["Повтор", "Фон, с", "Окно нагрузки, с", "PostgreSQL", "Payments.Api", "Ledger", "Коммитов payments, /с"], results.Select(BackgroundRow));

        string[] checkHeaders = ["Нагрузка подана", "Пороги", "`/invariants`", "Засчитан"];
        text.Append("## Медиана повторов\n\n");
        Table(text, ["Прогон", .. RunHeaders, .. columns.Select(column => column.Header), .. checkHeaders],
            runs.Select(MedianRow));

        text.Append("## Все повторы\n\n");
        Table(text, ["Повтор", .. RunHeaders, .. columns.Select(column => column.Header), .. checkHeaders],
            results.Select(RepeatRow));

        text.Append("## Окна повторов\n\n");
        text.Append("Время — для `ledger.payment.delay` и `ledger.batch.size` с фильтром `partition` в дашборде: по партициям эти цифры есть только там.\n\n");
        Table(text,
            ["Повтор", "Время", "Горячая партиция", "Сообщений в секунду: горячая / прочие в среднем", "Партиции экземпляров Ledger: сообщений в секунду",
             "Самый долгий промежуток между замерами, с", "Платежей в журнале", "Поиск зависших: как читал payments"],
            results.Select(WindowRow));

        text.Append("## Столбцы\n\n");
        text.Append("- **Отправлено, /с** — фактический темп: запросов, которые k6 действительно отправил, на секунду нагрузки. **До итога, /с** — платежи, дошедшие до `captured`, `declined` или `voided` по базе payments, на секунду нагрузки; ");
        text.Append("202 — ещё не итог. **captured, declined, voided** — доли этих исходов среди дошедших.\n");
        text.Append("- **мс на платёж** — процессорное время всех процессов с этим именем на один платёж, дошедший до итога, без фона. Окно — от старта k6 до момента, когда outbox, lag и очередь восстановления пусты: relay, журнал и восстановление входят в цену. ");
        text.Append("Фон — что те же процессы тратят за секунду без нагрузки: он снят перед повтором и вычтен за всю длину окна. Стоимость ответов 429 и незавершённых платежей делится на завершённые. ");
        text.Append("**Docker** — `vmmemWSL` и процессы Docker Desktop: Kafka, Redis и остальные контейнеры, снаружи их не различить. ");
        text.Append("**Весь стенд** — столбцы слева вместе с эмулятором банка и самой матрицей, без посторонних процессов. ");
        text.Append("Он показывает, стал ли платёж дешевле: сэкономленное одним процессом может забрать другой. Все процессы по отдельности — в `run-<повтор>-cpu.csv`.\n");
        text.Append("- **Коммитов** — рост `xact_commit` в `pg_stat_database` на платёж, тоже без фона. Каждая команда без `BEGIN` — своя транзакция, поэтому считаются и чтения, и команды relay. ");
        text.Append((batches, transitionBatches) switch
        {
            (true, true) => "Проведённый платёж — это доли в командах трёх пачек: `INSERT`, `authorized` и `captured`. Чем больше пачка, тем меньше доля. ",
            (true, false) => "Проведённый платёж — это две своих команды, `authorized` и итог, и доля в `INSERT` своей пачки: чем больше пачка, тем меньше доля. ",
            (false, true) => "Проведённый платёж — это свой `INSERT` и доли в командах двух пачек, `authorized` и `captured`: чем больше пачка, тем меньше доля. ",
            _ => "Проведённый платёж — это три команды: `INSERT`, `authorized` и итог. ",
        });
        text.Append(resets
            ? "Npgsql сбрасывает соединение из пула командой `DISCARD ALL`, и это ещё одна транзакция на команду, без записи на диск.\n"
            : "Соединения из пула не сбрасываются (`No Reset On Close=true`), поэтому команда даёт один коммит.\n");
        text.Append("- **Записей WAL** — сколько раз PostgreSQL записал журнал на диск (`wal_write` в `pg_stat_wal`) на платёж, без фона. Считается весь сервер: и Payments.Api, и Ledger. Коммиты, пришедшие одновременно, делят одну запись. ");
        text.Append("Коммит, который не ждёт диска, в «Коммитах» остаётся, а запись экономит. С PostgreSQL 18 этого счётчика нет, и в столбце прочерк.\n");
        text.Append("- **Платежей в одном INSERT** — сколько строк записала одна команда, среднее и p95 (95 % команд записали столько или меньше). Считается по базе payments: `created_at` — начало транзакции, у платежей одной команды он одинаковый. ");
        text.Append("Команды, не записавшие ни одной строки (все ключи идемпотентности повторные), не видны, а две команды, начатые в одну микросекунду, считаются одной: на 1000 в секунду это около 0,1 %.\n");
        text.Append("- **Платежей в одной записи captured** — то же для перехода в `captured`, по `updated_at`. Для `authorized` такой цифры нет: следующий переход пишет своё время поверх. Размер пачки там близкий, разницу видно по «Коммитам».\n");
        text.Append("- **Процессор ноутбука** — доля времени, когда логические процессоры были заняты чем угодно, пока работал k6. «—» — цифра не измерена.\n");
        text.Append("- **Посторонние процессы** — сколько логических процессоров в среднем за окно нагрузки заняло всё, что не относится к стенду: браузер, антивирус, сама Windows. Фон не вычтен: занятое ими стенду не досталось. " +
            "Процессы различаются по имени: другой PostgreSQL, приложения в WSL и лишние контейнеры сюда не попадают.\n");
        text.Append("- **p50, p99** — из итога k6; **hot 201** — только платежи горячего продавца с решением банка, без быстрых ответов 429.\n");
        text.Append("- **202** — доля ответов 202 у остальных продавцов и у горячего: банк не дал решения вовремя — таймаут, ответ 500 или открытый circuit breaker. ");
        text.Append("Такой платёж ждёт восстановления, которое спросит банк о решении позже.\n");
        text.Append("- **429 у other, у hot** — доля ответов 429 у остальных продавцов и у горячего: остальным до лимита далеко, и 429 у них — сбой лимитера; **hot прошло** — платежи горячего продавца, которые сервис принял (201 и 202), в секунду.\n");
        text.Append("- **Сверх лимита** — на сколько принятых платежей горячего продавца больше, чем пропускает его корзина токенов за прогон: ");
        text.Append(Numbers, $"всплеск и лимит за каждую секунду, {Count(settings.HotBurst)} + {Count(settings.HotTokensPerSecond)} × {options.DurationSeconds} = ");
        text.Append(Numbers, $"{Count(settings.HotBurst + (double)settings.HotTokensPerSecond * options.DurationSeconds)}.\n");
        text.Append("- **Сбоев Redis** — строк `Redis did not answer` в логах Payments.Api, всех экземпляров, за прогон: столько раз Redis не ответил лимитеру за 100 мс. ");
        text.Append("Одна строка — один сбой: лимит на это время у каждого экземпляра Payments.Api свой, в памяти, пока пробный запрос не получит ответ Redis. ");
        text.Append("До шага 4а этапа 3 лимит в такие моменты не действовал совсем, а breaker мерцал, и строк на один сбой было много. Сколько платежей прошло сверх лимита, видно по «Сверх лимита».\n");
        text.Append("- **Не отправлено** — `dropped_iterations` от числа запланированных платежей.\n");
        text.Append(Numbers, $"- **Нагрузка подана** — потеряно не больше {RunResult.MaxLostLoadPercent} % запланированных платежей. В потери входят неотправленные платежи и ответы 429. При включённом лимитере исключаем из потерь ответы 429 горячему продавцу. Повтор, где нагрузка не подана, остаётся в медианах: k6 пропускает платежи, когда стенд отвечает медленно, ");
        text.Append("и без таких повторов прогон выглядел бы быстрее, чем он есть. Знак «≥» у p99 — задержка занижена: ответов на неотправленные платежи в ней нет, а ответы 429 быстрые.\n");
        text.Append("- **Пороги** — задержка и ошибки из `load/payments.js`; потерянные платежи — в «Нагрузка подана».\n");
        text.Append("- **Засчитан** — в каждом повторе прогона замер действителен, нагрузка подана, пороги пройдены и журнал сошёлся, а сверка после серии с `--fresh` не нашла расхождений. Сколько было повторов, эта отметка не проверяет.\n");
        text.Append("- **Через восстановление** — доля платежей повтора, которым итоговый статус дало восстановление: последнее изменение пришло через `Recovery:StaleAfter` ");
        text.Append(Numbers, $"({Count(settings.StaleAfter.TotalSeconds)} с) или позже после создания. Без антифрода это платежи без ответа банка (те же 202), с ним — ещё и без решения антифрода от порога fail open. ");
        text.Append("**Отменено у other** — сколько платежей остальных продавцов `voided`, **у hot** — доля `voided` от платежей горячего продавца в базе (без 429). **Очередь пуста через** — когда после нагрузки опустела очередь восстановления `pending_payments`; ");
        text.Append("следующий повтор начинается только после этого, и итоги платежей читаются тоже после.\n");
        text.Append(Numbers, $"- **Недействителен** — повтор, после которого очередь восстановления не опустела за {RecoveryWait.AfterLoadTimeout.TotalMinutes:0} мин, или чистый прогон (`--outcomes`), ");
        text.Append(Numbers, $"где нужным исходом закончилось меньше {RepeatFlaw.PurePercent} % созданных платежей, или повтор, в котором не создано ни одного платежа или при пустой очереди остались платежи без итогового статуса, или повтор, во время которого посторонние процессы заняли больше {options.MaxForeignCores} логического процессора, или повтор, после которого `/invariants` нарушены или не ответили, у проведённого платежа нет проводок или Ledger отклонил событие. ");
        text.Append("В медианы он не входит; «повторов 2 из 3» в названии прогона — сколько повторов в медиане. `/invariants` в медианах — по всем повторам: нарушенный журнал — ошибка в любом из них, и серия на нём останавливается.\n");
        if (options.Antifraud)
        {
            text.Append("- **Без решения антифрода** — предупреждений HttpAntifraud в логах Payments.Api за прогон, в секунду: 5xx или таймаут, в запросе и в восстановлении. ");
            text.Append("Пока circuit breaker разомкнут, проверка в лог не пишется, поэтому рядом — **размыканий breaker** (`OnCircuitOpened` конвейера `IAntifraud-standard`). ");
            text.Append("**Fail open** — платежи, проведённые без проверки, от всех платежей повтора; **пауз восстановления** — строк `Antifraud unavailable, recovery paused`.\n");
            text.Append("- **Антифрод, ядер** — медиана `docker stats` контейнера антифрода за нагрузку, раз в секунду; 1 — одно ядро.\n");
        }
        text.Append("- **Outbox** — возраст самой старой строки outbox, **lag** — сообщения партиции, ещё не закоммиченные Ledger; максимум замеров раз в секунду. ");
        text.Append("Горячая партиция — та, в которую за прогон пришло больше всего сообщений.\n");
        text.Append("- **Догнал за** — сколько после конца нагрузки outbox пустел, а lag всех партиций становился 0. Замер раз в секунду, поэтому «≤ 1» — догнал сразу.\n");
        text.Append("- **Задержка журнала** — от команды, которая перевела платёж в `captured`, до команды Ledger, которая записала его проводки: outbox, relay, Kafka и пачка Ledger. ");
        text.Append("По проведённым платежам повтора, у которых есть проводки; время — начало обеих транзакций в PostgreSQL.\n");
        text.Append(Numbers, $"- **Запись, пик** — быстрее всего Ledger записывал горячую партицию и весь журнал: на сколько продвинулись закоммиченные смещения за {Count(BacklogSummary.PeakWindow.TotalSeconds)} с замеров, в секунду. ");
        text.Append("Пока партиция отстаёт, это скорость её писателя; пока не отстаёт — только то, что в неё приходит.\n");
        text.Append("- **`/invariants`** — проверка журнала после повтора: двойная запись, балансы равны проводкам, сумма всех балансов — ноль. ");
        text.Append("«нет ответа» — Ledger не ответил, журнал не проверен, и повтор недействителен.\n");
        text.Append(Numbers, $"- **Самый долгий промежуток между замерами** — обычно секунда. Дольше — замер не удался или отброшен: Postgres или Kafka отвечали дольше {Count(Backlog.SlowSample.TotalSeconds)} с, ");
        text.Append("и lag в нём был бы завышен. За такой промежуток максимумы outbox и lag не видны.\n");
        text.Append("- **Платежей в журнале** — `payments` из ответа `/invariants`: журнал растёт от повтора к повтору, и проверка вместе с ним.\n");
        text.Append("- **Партиции экземпляров Ledger** — какие партиции были у каждого экземпляра в начале повтора и сколько сообщений в секунду в них пришло; горячая — жирным.\n");
        text.Append("- **HOT-обновлений** — доля обновлений `payments` за повтор, которые остались HOT, по `pg_stat_user_tables`: смена статуса без новых записей в индексах. ");
        text.Append("**Поиск зависших** — выборка `PaymentRecovery` (платежи в `created` старше 30 с, 100 штук), один раз после повтора, по `EXPLAIN ANALYZE`; ");
        text.Append("в «Окнах повторов» — каким узлом он читал `payments` и сколько страниц по 8 КБ тронул. Восстановление делает такую выборку каждые 10 секунд.\n\n");
        text.Append("Рядом с таблицей: `run-<повтор>.json` и `.txt` — итог и вывод k6, `.html` — его графики, `-backlog.csv` — замеры раз в секунду (первый — перед нагрузкой; в последних столбцах — сколько отвечали Postgres и Kafka), ");
        text.Append("`-cpu.csv` — все процессы ноутбука: сколько логических процессоров каждый занимал в фоне и в окне нагрузки, `-invariants.json` — ответ `/invariants`; логи сервисов и сборки.\n");

        if (options.Antifraud)
            foreach (var result in results)
                text.AppendLine(File.ReadAllText(System.IO.Path.Combine(System.IO.Path.GetDirectoryName(path)!,
                    $"run-{result.Label}-antifraud.md")));

        File.WriteAllText(path, text.ToString(), new UTF8Encoding(encoderShouldEmitUTF8Identifier: false));

        string[] MedianRow(IGrouping<string, RunResult> repeats) =>
        [
            MedianName(repeats),
            .. RunCells(repeats.First().Run),
            .. columns.Select(column => column.Cell(Median(Counted(repeats).Select(column.Value)), Counted(repeats).All(result => result.LoadDelivered))),
            Delivered(Counted(repeats)),
            Agreed(Counted(repeats).Select(result => (bool?)result.PerformancePassed).ToList(), "не прошли"),
            // Of the invalid repeats as well: a broken ledger is a bug in any of them.
            Agreed(repeats.Select(result => result.Ledger?.Ok).ToList(), "нарушены"),
            // Of all the repeats too: an invalid one confirms nothing.
            YesNo(!verification.RejectsSeries && repeats.All(result => result.Passed)),
        ];

        string[] RepeatRow(RunResult result) =>
        [
            RepeatName(result),
            .. RunCells(result.Run),
            .. columns.Select(column => column.Cell(column.Value(result), result.LoadDelivered)),
            YesNo(result.LoadDelivered),
            result.PerformancePassed ? "ok" : string.Join(", ", result.K6.CrossedPerformance.Select(threshold => $"`{threshold}`")),
            result.Ledger switch { null => "нет ответа", { Ok: true } => "ok", _ => "нарушены" },
            YesNo(!verification.RejectsSeries && result.Passed),
        ];
    }

    private static void WriteVerification(StringBuilder text, SeriesVerification verification)
    {
        text.Append("## Сверка журнала с Payments.Api\n\n");
        text.Append(verification.Status switch
        {
            VerificationStatus.Pending => "Ещё не выполнялась: она идёт после последнего повтора. До неё отметки «Засчитан» предварительные.",
            VerificationStatus.Skipped => "Пропущена: платежей `--prefill` намеренно нет в журнале, и сверка нашла бы их все.",
            VerificationStatus.Passed => "Пройдена: у каждого проведённого платежа есть его проводки, суммы и счета совпадают.",
            VerificationStatus.Failed => "**Не пройдена.** ",
            _ => "**Не завершилась**, причина — в `ledger-verify.log`. ",
        });
        if (verification.RejectsSeries)
            text.Append("Базы перед серией очищены, поэтому ни один её прогон не засчитан.");
        else if (verification.Status is VerificationStatus.Failed or VerificationStatus.NotCompleted)
            text.Append("Это предупреждение: серия шла без `--fresh`, и расхождение могло остаться от прошлых серий.");
        text.Append("\n\n");

        if (verification.Findings.Count > 0)
            text.Append("```text\n").AppendJoin('\n', verification.Findings).Append("\n```\n\n");
    }

    private static readonly Column[] CostColumns =
    [
        new("Отправлено, /с", r => r.SentPerSecond, Count),
        new("Не отправлено", DroppedShare, Percent),
        new("До итога, /с", r => r.FinalPerSecond, Count),
        new("captured", r => Share(r.Outcomes.Captured, r.Outcomes.Final), Percent),
        new("declined", r => Share(r.Outcomes.Declined, r.Outcomes.Final), Percent),
        new("voided", r => Share(r.Outcomes.Voided, r.Outcomes.Final), Percent),
        new("PostgreSQL, мс на платёж", r => r.Cost.Milliseconds(PaymentCost.Postgres), Hundredths),
        new("Payments.Api, мс на платёж", r => r.Cost.Milliseconds(PaymentCost.PaymentsApi), Hundredths),
        new("Ledger, мс на платёж", r => r.Cost.Milliseconds(PaymentCost.Ledger), Hundredths),
        new("k6, мс на платёж", r => r.Cost.Milliseconds(PaymentCost.K6), Hundredths),
        new("Docker, мс на платёж", r => r.Cost.DockerMilliseconds, Hundredths),
        new("Весь стенд, мс на платёж", r => r.Cost.StandMilliseconds, Hundredths),
        new("Коммитов payments на платёж", r => r.Cost.PaymentsCommits, Hundredths),
        new("Записей WAL на платёж", r => r.Cost.WalWrites, Hundredths),
        new("Коммитов ledger на платёж", r => r.Cost.LedgerCommits, value => value is { } v ? v.ToString("0.0000", Numbers) : "—"),
        new("Платежей в одном INSERT", r => r.Inserts.Average, value => value is { } v ? v.ToString("0.0", Numbers) : "—"),
        new("Платежей в одном INSERT, p95", r => r.Inserts.Statements > 0 ? r.Inserts.P95 : null, Count),
        new("Платежей в одной записи captured", r => r.Captures.Average, value => value is { } v ? v.ToString("0.0", Numbers) : "—"),
        new("Процессор ноутбука", r => r.Cost.BusyShare, Percent),
        new("Посторонние процессы, логических процессоров", r => r.Cost.ForeignCores, Hundredths),
    ];

    /// <summary>The repeats a median is taken of.</summary>
    private static List<RunResult> Counted(IEnumerable<RunResult> repeats) => [.. repeats.Where(result => result.Valid)];

    // The name of a median says how many repeats it is of, when that is not all of them.
    private static string MedianName(IGrouping<string, RunResult> repeats) =>
        Counted(repeats).Count is var counted && counted < repeats.Count()
            ? $"{repeats.Key} (повторов {counted} из {repeats.Count()})"
            : repeats.Key;

    private static string RepeatName(RunResult result) => result.Valid ? result.Label : $"{result.Label} (недействителен)";

    private static string[] CostRow(string name, MatrixRun run, IReadOnlyList<RunResult> repeats) =>
    [
        name,
        run.Outcome switch
        {
            RunOutcome.Mix => "как есть",
            RunOutcome.Captured => "все captured",
            RunOutcome.Declined => "все declined",
            _ => "все voided",
        },
        Count(run.Rate),
        .. CostColumns.Select(column => column.Format(Median(repeats.Select(column.Value)))),
    ];

    /// <summary>
    /// The check of the prices by outcome: a mixed run must cost what its shares and the prices of the pure runs say.
    /// Only for a run done both mixed and with every outcome the mix has.
    /// </summary>
    private static void WriteOutcomes(StringBuilder text, IEnumerable<RunResult> results)
    {
        var runs = Counted(results).GroupBy(result => result.Run.Name).ToList();
        var lines = new List<string[]>();
        foreach (var mix in runs.Where(repeats => repeats.First().Run.Outcome == RunOutcome.Mix))
        {
            double? MedianOf(RunOutcome outcome, Func<RunResult, double?> value) =>
                Median(runs.Where(repeats => repeats.First().Run.Id == mix.First().Run.Id && repeats.First().Run.Outcome == outcome)
                    .SelectMany(repeats => repeats).Select(value));

            string Check(Func<RunResult, double?> price)
            {
                var expected = 0.0;
                foreach (var (outcome, count) in ((RunOutcome, Func<RunResult, long>)[])
                    [(RunOutcome.Captured, r => r.Outcomes.Captured), (RunOutcome.Declined, r => r.Outcomes.Declined), (RunOutcome.Voided, r => r.Outcomes.Voided)])
                {
                    var share = Median(mix.Select(r => Share(count(r), r.Outcomes.Final))) ?? 0;
                    if (share == 0)
                        continue;
                    if (MedianOf(outcome, price) is not { } pure)
                        return "—";
                    expected += share * pure;
                }
                return $"{Hundredths(expected)} / {Hundredths(Median(mix.Select(price)))}";
            }

            // Every outcome the mix has must have a pure run: with one missing there is nothing to add up.
            bool Has(RunOutcome outcome) => runs.Any(repeats => repeats.First().Run.Id == mix.First().Run.Id && repeats.First().Run.Outcome == outcome);
            if ((Has(RunOutcome.Captured) || mix.All(r => r.Outcomes.Captured == 0)) && (Has(RunOutcome.Declined) || mix.All(r => r.Outcomes.Declined == 0))
                && (Has(RunOutcome.Voided) || mix.All(r => r.Outcomes.Voided == 0)))
                lines.Add([mix.Key, Check(r => r.Cost.Milliseconds(PaymentCost.Postgres)), Check(r => r.Cost.Milliseconds(PaymentCost.PaymentsApi)),
                    Check(r => r.Cost.Milliseconds(PaymentCost.Ledger)), Check(r => r.Cost.PaymentsCommits)]);
        }

        if (lines.Count == 0)
            return;

        text.Append("Проверка цены исходов: сколько стоил бы платёж смешанного прогона по ценам чистых прогонов и долям исходов / сколько вышло на замере. Большое расхождение — шум или исход, цена которого зависит от соседей.\n\n");
        Table(text, ["Прогон", "PostgreSQL, мс", "Payments.Api, мс", "Ledger, мс", "Коммитов payments"], lines);
    }

    private static string[] BackgroundRow(RunResult result) =>
    [
        result.Label,
        Count(result.Cost.Background.Length.TotalSeconds),
        Count(result.Cost.Load.Length.TotalSeconds),
        Hundredths(result.Cost.BackgroundCores(PaymentCost.Postgres)),
        Hundredths(result.Cost.BackgroundCores(PaymentCost.PaymentsApi)),
        Hundredths(result.Cost.BackgroundCores(PaymentCost.Ledger)),
        Count(result.Cost.Background.PaymentsCommitsPerSecond),
    ];

    /// <summary>
    /// A number of the tables: its header, its value in a repeat (null: does not apply to the run), how to print it.
    /// CutByDrops: the payments k6 did not send are missing from it, so without the whole load it is a lower bound.
    /// </summary>
    private sealed record Column(string Header, Func<RunResult, double?> Value, Func<double?, string> Format, bool CutByDrops = false)
    {
        public string Cell(double? value, bool loadDelivered) =>
            CutByDrops && !loadDelivered && value is not null ? $"≥ {Format(value)}" : Format(value);
    }

    private static Column[] Columns(StandSettings settings, MatrixOptions options) =>
    [
        new("p50 other, мс", r => r.K6.P50Other, value => value is { } v ? v.ToString("0.0", Numbers) : "—"),
        new("p99 other, мс", r => r.K6.P99Other, Milliseconds, CutByDrops: true),
        new("p99 hot, мс", r => r.Run.HasHotMerchant ? r.K6.P99Hot : null, Milliseconds, CutByDrops: true),
        new("p99 hot 201, мс", r => r.Run.HasHotMerchant ? r.K6.P99Hot201 : null, Milliseconds, CutByDrops: true),
        new("202 у other", r => r.K6.Other202Share, Percent),
        new("202 у hot", r => r.Run.HasHotMerchant ? r.K6.Hot202Share : null, Percent),
        new("429 у other", r => Share(r.K6.OtherRateLimited, r.K6.OtherRequests), Percent),
        new("429 у hot", r => r.Run.HasHotMerchant ? (double)r.K6.HotRateLimited / r.K6.HotRequests : null, Percent),
        new("hot прошло, /с", r => r.Run.HasHotMerchant ? (double)r.HotAccepted / r.DurationSeconds : null, Count),
        new("Сверх лимита", r => r.Run.HasHotMerchant && r.Run.Limiter ? r.OverLimit(settings) : null, Count),
        new("Сбоев Redis", r => r.Run.Limiter ? r.LimiterOutages : null, Count),
        new("Не отправлено", DroppedShare, Percent),
        new("Outbox, макс. возраст, с", r => r.Backlog.OutboxMaxAgeSeconds, Seconds),
        new("Lag горячей партиции, макс.", r => r.HotPartitionLagMax, Count),
        new("Lag прочих партиций, макс.", r => r.OtherPartitionsLagMax, Count),
        new("Запись горячей партиции, пик /с", r => r.HotPartitionPeakWrite, Count),
        new("Запись журнала, пик /с", r => r.Backlog.PeakWriteTotal, Count),
        new("Догнал за, с", r => r.Backlog.CaughtUpSeconds, CatchUp),
        new("Задержка журнала p50, мс", r => r.Delay?.P50, Milliseconds),
        new("Задержка журнала p99, мс", r => r.Delay?.P99, Milliseconds),
        new("HOT-обновлений", r => r.HotShare, share => share is { } v ? $"{(v * 100).ToString("0.#", Numbers)} %" : "—"),
        new("Поиск зависших, мс", r => r.StaleSearch.Milliseconds, Milliseconds),
        new("Через восстановление", r => Share(r.Outcomes.Recovered, r.Outcomes.Made), Percent),
        new("Отменено у other", r => r.Outcomes.VoidedOther, Count),
        new("Отменено у hot", r => r.Run.HasHotMerchant ? Share(r.Outcomes.VoidedHot, r.Outcomes.MadeHot) : null, Percent),
        new("Очередь пуста через, с", r => r.QueueEmptySeconds, CatchUp),
        .. options.Antifraud
            ? (Column[])
            [
                new("Без решения антифрода, /с", r => r.Antifraud is { } a ? (double)a.Unknown / r.DurationSeconds : null, Count),
                new("Размыканий breaker", r => r.Antifraud?.CircuitOpened, Count),
                new("Fail open", r => r.Antifraud is { } a ? Share(a.FailOpen, r.Outcomes.Made) : null, Percent),
                new("Пауз восстановления", r => r.Antifraud?.RecoveryPaused, Count),
                new("Антифрод, ядер", r => r.AntifraudCores, cores => cores is { } v ? v.ToString("0.00", Numbers) : "—"),
            ]
            : [],
    ];

    private static double? DroppedShare(RunResult r) => r.DroppedShare;

    private static string YesNo(bool value) => value ? "да" : "нет";

    // In how many of the repeats of the median the stand got the load of the run.
    private static string Delivered(List<RunResult> repeats) =>
        repeats.Count == 0 ? "—"
        : repeats.Count(result => result.LoadDelivered) is var delivered && delivered == repeats.Count ? "да"
        : $"в {delivered} из {repeats.Count}";

    private static double? Share(long part, long whole) => whole > 0 ? (double)part / whole : null;

    private static string[] RunCells(MatrixRun run) =>
        [Count(run.Rate), run.HotShare.ToString("0.##", Numbers), run.Limiter ? "вкл." : "выкл."];

    private static string[] WindowRow(RunResult result) =>
    [
        result.Label,
        $"{result.K6.Started:HH:mm:ss}–{result.K6.Finished:HH:mm:ss}",
        result.HotPartition?.ToString(Numbers) ?? "—",
        $"{Count(result.HotPartitionMessagesPerSecond)} / {Count(result.OtherPartitionsMessagesPerSecond)}",
        LedgerMembers(result),
        Count(result.Backlog.LongestGapSeconds),
        Count(result.Ledger?.Payments),
        $"{result.StaleSearch.Scan}, {Count(result.StaleSearch.Pages)} страниц",
    ];

    // "0, 1, 2, **3**: 957; 4, 5, 6, 7: 43": the partitions of each instance and the messages a second that came to them.
    private static string LedgerMembers(RunResult result) =>
        result.LedgerMembers is { Count: > 0 } members
            ? string.Join("; ", members.Select(partitions =>
                $"{string.Join(", ", partitions.Select(p => p == result.HotPartition ? $"**{p}**" : $"{p}"))}: {Count(result.MessagesPerSecond(partitions))}"))
            : "—";

    private static void Table(StringBuilder text, IReadOnlyList<string> header, IEnumerable<string[]> rows)
    {
        text.Append("| ").AppendJoin(" | ", header).Append(" |\n");
        text.Append('|').AppendJoin('|', header.Select(_ => "---")).Append("|\n");

        foreach (var row in rows)
            text.Append("| ").AppendJoin(" | ", row).Append(" |\n");

        text.Append('\n');
    }

    private static double? Median(IEnumerable<double?> values)
    {
        var sorted = values.OfType<double>().Order().ToList();
        if (sorted.Count == 0)
            return null;

        var middle = sorted.Count / 2;
        return sorted.Count % 2 == 1 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
    }

    // A check in the median line: ok if every repeat passed it, otherwise in how many it did not
    // and in how many there was no answer (null).
    private static string Agreed(List<bool?> passed, string failed)
    {
        if (passed.Count == 0)
            return "—"; // every repeat of the run is invalid

        var notPassed = passed.Count(ok => ok == false);
        var unanswered = passed.Count(ok => ok is null);

        if (notPassed == 0 && unanswered == 0)
            return "ok";

        var notes = new List<string>();

        if (notPassed > 0)
            notes.Add($"{failed} в {notPassed} из {passed.Count}");

        if (unanswered > 0)
            notes.Add($"нет ответа в {unanswered} из {passed.Count}");

        return string.Join(", ", notes);
    }

    // "—": the number does not apply to the run. Thousands are split from five digits on, as in docs/load-testing.md:
    // 1500, but 24 400. A small median of two repeats keeps its half: 0,5 outages, not 1.
    private static string Count(double? value) =>
        value is { } v ? v.ToString(Math.Abs(v) >= 10_000 ? "#,0" : Math.Abs(v) < 10 ? "0.#" : "0", Numbers) : "—";

    // A decimal below 10 ms, as in docs/load-testing.md: 3,3 but 48.
    private static string Milliseconds(double? value) =>
        value is { } v && v < 10 ? v.ToString("0.0", Numbers) : Count(value);

    // Rounded first and + 0.0: a hair below the background would print as -0,00.
    private static string Hundredths(double? value) =>
        value is { } v ? (Math.Round(v, 2) + 0.0).ToString("0.00", Numbers) : "—";

    private static string Seconds(double? value) =>
        value is { } v ? v.ToString("0.0", Numbers) : "—";

    // The backlog is sampled once a second, so "caught up by the first sample after the load" is all a second or less says.
    private static string CatchUp(double? value) =>
        value is <= 1 ? "≤ 1" : Count(value);

    private static string Percent(double? share)
    {
        if (share is not { } value)
            return "—";

        var percent = value * 100;
        return percent.ToString(percent < 1 ? "0.##" : percent < 10 ? "0.#" : "0", Numbers) + " %";
    }
}
