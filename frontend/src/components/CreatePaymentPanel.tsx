import { useEffect, useId, useRef, useState, type FormEvent } from "react";
import { ApiError, createPayment, getPayment, isPending, type Payment } from "../api";
import { describeError } from "../errors";
import { parseAmount, parseMerchantId } from "../format";
import { hasPendingAttempt, idempotencyKeyFor, settleIdempotencyKey } from "../idempotency";
import { sleep } from "../sleep";
import { PanelHeading } from "./PanelHeading";
import { PaymentCard } from "./PaymentCard";

/** Payments API answers 202 while the saga decides; the panel asks for the outcome for this long. */
const POLL_INTERVAL_MS = 1_000;
const POLL_DEADLINE_MS = 30_000;

/**
 * The only errors that end an attempt. 400: the request itself is wrong, no attempt with it can have created a payment.
 * 422: the key belongs to another payment, sending it again cannot succeed. Any other error leaves the outcome unknown,
 * a 4xx too: a 429 comes from the rate limiter, before Payments API looks for the payment of an earlier attempt whose
 * response was lost, and a proxy on the way can answer 404 or 408. Keeping a key nobody used costs nothing.
 */
function endsAttempt(error: unknown): boolean {
  return error instanceof ApiError && (error.status === 400 || error.status === 422);
}

interface PaymentInput {
  merchantId: number;
  amount: number;
  /** The same for the same payment: finds the key of its earlier attempt. */
  fingerprint: string;
}

/** Throws the message for the user if a field is wrong. */
function parseInput(merchantId: string, amount: string): PaymentInput {
  const parsed = { merchantId: parseMerchantId(merchantId), amount: parseAmount(amount) };
  return { ...parsed, fingerprint: `${parsed.merchantId}:${parsed.amount}:RUB` };
}

/** The fields hold a payment that was already sent and whose outcome is not known. */
function isUnresolved(merchantId: string, amount: string): boolean {
  try {
    return hasPendingAttempt(parseInput(merchantId, amount).fingerprint);
  } catch {
    return false;
  }
}

export function CreatePaymentPanel() {
  const headingId = useId();
  const amountId = useId();
  const amountHintId = useId();
  const unresolvedId = useId();
  const [merchantId, setMerchantId] = useState("");
  const [amount, setAmount] = useState("");
  const [payment, setPayment] = useState<Payment | null>(null);
  const [message, setMessage] = useState("");
  const [error, setError] = useState("");
  const [creating, setCreating] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  const active = useRef<AbortController | null>(null);

  useEffect(() => () => active.current?.abort(), []);

  async function pollUntilFinal(created: Payment, signal: AbortSignal) {
    const deadline = Date.now() + POLL_DEADLINE_MS;
    try {
      while (Date.now() < deadline) {
        await sleep(POLL_INTERVAL_MS, signal);
        const latest = await getPayment(created.id, signal);
        setPayment(latest);
        if (!isPending(latest.status)) {
          setMessage("Платёж завершён. Итоговый статус получен из Payments API.");
          return;
        }
      }
      setMessage("Платёж всё ещё обрабатывается. Можно проверить его позже кнопкой «Обновить статус».");
    } catch (pollError) {
      if (!signal.aborted)
        setMessage(`Платёж создан, но статус не удалось обновить: ${describeError(pollError, "lookup")}`);
    }
  }

  // Read on every render: the keys change only in send(), and it sets the state each time.
  const unresolved = !creating && isUnresolved(merchantId, amount);

  function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    void send("retry");
  }

  /**
   * "retry": the same payment sent again, after a lost response, even after F5, goes with the same key.
   * "new": the user wants one more payment like the unresolved one, so its key is given up.
   */
  async function send(intent: "retry" | "new") {
    setError("");
    setMessage("");

    let input: PaymentInput;
    try {
      input = parseInput(merchantId, amount);
    } catch (validationError) {
      setError(validationError instanceof Error ? validationError.message : "Проверьте введённые данные.");
      return;
    }

    if (intent === "new") settleIdempotencyKey(input.fingerprint);
    const key = idempotencyKeyFor(input.fingerprint);

    active.current?.abort();
    const controller = new AbortController();
    active.current = controller;
    setCreating(true);

    try {
      const created = await createPayment(
        { merchantId: input.merchantId, amount: input.amount, currency: "RUB" },
        key,
        controller.signal,
      );
      settleIdempotencyKey(input.fingerprint);
      setPayment(created);

      if (isPending(created.status)) {
        setMessage("Платёж принят. Проверяем его статус…");
        await pollUntilFinal(created, controller.signal);
      } else {
        setMessage("Ответ получен от Payments API.");
      }
    } catch (createError) {
      if (endsAttempt(createError)) settleIdempotencyKey(input.fingerprint);
      if (!controller.signal.aborted) setError(describeError(createError, "create"));
    } finally {
      if (active.current === controller) active.current = null;
      if (!controller.signal.aborted) setCreating(false);
    }
  }

  async function refresh() {
    if (!payment) return;
    setRefreshing(true);
    try {
      const latest = await getPayment(payment.id);
      setPayment(latest);
      setMessage(isPending(latest.status) ? "Платёж ещё обрабатывается." : "Статус платежа обновлён.");
    } catch (refreshError) {
      setMessage(describeError(refreshError, "lookup"));
    } finally {
      setRefreshing(false);
    }
  }

  return (
    <section className="panel create-panel" aria-labelledby={headingId}>
      <PanelHeading id={headingId} icon="↗" kicker="Новая операция" title="Создать платёж" />
      <form className="form-stack" onSubmit={handleSubmit}>
        <label>
          ID продавца
          <input
            value={merchantId}
            onChange={(event) => setMerchantId(event.target.value)}
            inputMode="numeric"
            placeholder="Например, 42"
            required
          />
        </label>
        {/* The label names the field with its text alone: the currency suffix and the hint stay out of the name,
            and the hint reaches a screen reader as the field's description. */}
        <div className="field">
          <label htmlFor={amountId}>Сумма платежа</label>
          <div className="input-suffix">
            <input
              id={amountId}
              aria-describedby={amountHintId}
              value={amount}
              onChange={(event) => setAmount(event.target.value)}
              inputMode="decimal"
              placeholder="1250,00"
              required
            />
            <span aria-hidden="true">₽ RUB</span>
          </div>
          <small id={amountHintId} className="field-hint">
            В рублях; в API сумма уходит в копейках.
          </small>
        </div>
        {unresolved && (
          <p id={unresolvedId} className="message warning-message" role="status">
            Такой платёж уже отправлялся, но его результат неизвестен: он мог пройти. «Повторить попытку» не создаст
            дубль. «Создать новый платёж» отправит ещё один, и если прошлый прошёл, платежей станет два.
          </p>
        )}
        <button
          className="primary-button"
          type="submit"
          disabled={creating}
          aria-describedby={unresolved ? unresolvedId : undefined}
        >
          {creating ? (
            <>
              <span className="spinner" />
              Обрабатываем…
            </>
          ) : unresolved ? (
            "Повторить попытку"
          ) : (
            "Создать платёж"
          )}
        </button>
        {unresolved && (
          <button
            className="secondary-button"
            type="button"
            aria-describedby={unresolvedId}
            onClick={() => void send("new")}
          >
            Создать новый платёж
          </button>
        )}
      </form>
      {error && (
        <p className="message error-message" role="alert">
          {error}
        </p>
      )}
      {payment && (
        <PaymentCard
          payment={payment}
          message={message}
          onRefresh={() => void refresh()}
          refreshing={creating || refreshing}
        />
      )}
    </section>
  );
}
