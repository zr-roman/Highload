import { useId, useState, type FormEvent } from "react";
import { getPaymentHistory, paymentStatusLabels, type HistoryQuery, type PaymentPage } from "../api";
import { describeError } from "../errors";
import { minorUnitsToRubles, parseMerchantId } from "../format";
import { useRequest } from "../useRequest";
import { PanelHeading } from "./PanelHeading";

type HistoryStatus = NonNullable<HistoryQuery["status"]>;

export function PaymentHistoryPanel() {
  const headingId = useId();
  const [merchantId, setMerchantId] = useState("");
  const [status, setStatus] = useState<HistoryStatus | "">("");
  const [from, setFrom] = useState("");
  const [to, setTo] = useState("");
  const [search, setSearch] = useState<HistoryQuery | null>(null);
  const history = useRequest<PaymentPage>();

  function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    try {
      const id = parseMerchantId(merchantId);
      const fromDate = from ? new Date(from) : null;
      const toDate = to ? new Date(to) : null;
      if ((fromDate && Number.isNaN(fromDate.getTime())) || (toDate && Number.isNaN(toDate.getTime()))) {
        throw new Error("Введите корректные даты.");
      }
      if (fromDate && toDate && fromDate >= toDate) {
        throw new Error("Дата окончания должна быть позже даты начала.");
      }
      const query: HistoryQuery = {
        merchantId: id,
        status: status || undefined,
        from: fromDate?.toISOString(),
        to: toDate?.toISOString(),
      };
      setSearch(query);
      void history.run((signal) => getPaymentHistory(query, undefined, signal));
    } catch (error) {
      setSearch(null);
      history.fail(error);
    }
  }

  function nextPage() {
    if (search && history.data?.nextCursor) {
      const cursor = history.data.nextCursor;
      void history.run((signal) => getPaymentHistory(search, cursor, signal), { keepData: true });
    }
  }

  return (
    <section className="panel history-panel" aria-labelledby={headingId}>
      <PanelHeading id={headingId} icon="≡" kicker="Операции продавца" title="История платежей" />
      <p className="history-note">Здесь показаны завершённые платежи. Новый платёж может появиться с задержкой.</p>
      <form className="history-filters" onSubmit={handleSubmit}>
        <label>
          ID продавца
          <input
            value={merchantId}
            onChange={(event) => setMerchantId(event.target.value)}
            inputMode="numeric"
            required
          />
        </label>
        <label>
          Статус
          <select value={status} onChange={(event) => setStatus(event.target.value as HistoryStatus | "")}>
            <option value="">Все итоговые</option>
            <option value="captured">Проведён</option>
            <option value="declined">Отклонён</option>
            <option value="voided">Отменён</option>
          </select>
        </label>
        <label>
          Создан с
          <input type="datetime-local" value={from} onChange={(event) => setFrom(event.target.value)} />
        </label>
        <label>
          Создан до, не включая
          <input type="datetime-local" value={to} onChange={(event) => setTo(event.target.value)} />
        </label>
        <button className="primary-button" type="submit" disabled={history.loading}>
          {history.loading ? "Загружаем…" : "Показать историю"}
        </button>
      </form>
      {history.error !== null && (
        <p className="message error-message" role="alert">
          {describeError(history.error, "history")}
        </p>
      )}
      {history.data && (
        <div aria-live="polite" aria-busy={history.loading}>
          {history.data.items.length === 0 ? (
            <p className="empty-state">Завершённые платежи не найдены.</p>
          ) : (
            <div className="history-table-wrap">
              <table className="history-table">
                <thead>
                  <tr>
                    <th>ID платежа</th>
                    <th>Создан</th>
                    <th>Сумма</th>
                    <th>Комиссия</th>
                    <th>Статус</th>
                  </tr>
                </thead>
                <tbody>
                  {history.data.items.map((payment) => (
                    <tr key={payment.id}>
                      <td className="mono">{payment.id}</td>
                      <td>{new Date(payment.createdAt).toLocaleString("ru-RU")}</td>
                      <td>{minorUnitsToRubles(payment.amount)}</td>
                      <td>{payment.fee === null ? "—" : minorUnitsToRubles(payment.fee)}</td>
                      <td>{paymentStatusLabels[payment.status]}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
          {history.data.nextCursor && (
            <button
              className="secondary-button history-next"
              type="button"
              onClick={nextPage}
              disabled={history.loading}
            >
              Следующая страница
            </button>
          )}
        </div>
      )}
    </section>
  );
}
