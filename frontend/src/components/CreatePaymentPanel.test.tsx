import { act, fireEvent, render, screen } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { ApiError, createPayment, getPayment } from "../api";
import { capturedPayment as payment } from "../testing";
import { CreatePaymentPanel } from "./CreatePaymentPanel";

vi.mock("../api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api")>()),
  createPayment: vi.fn(),
  getPayment: vi.fn(),
}));

const submitButton = () => screen.getByRole("button", { name: /^(Создать платёж|Повторить попытку)$/ });

function fill(merchantId = "42", amount = "1250,50") {
  fireEvent.change(screen.getByLabelText("ID продавца"), { target: { value: merchantId } });
  fireEvent.change(screen.getByLabelText("Сумма платежа"), { target: { value: amount } });
}

function submit(merchantId?: string, amount?: string) {
  fill(merchantId, amount);
  fireEvent.click(submitButton());
}

/** Submits and waits until the form takes the next submit: a click on the disabled button would be lost. */
async function submitAndSettle(merchantId?: string, amount?: string) {
  const sent = vi.mocked(createPayment).mock.calls.length;
  submit(merchantId, amount);
  await vi.waitFor(() => {
    expect(createPayment).toHaveBeenCalledTimes(sent + 1);
    expect(submitButton()).toBeEnabled();
  });
}

const keysSent = () => vi.mocked(createPayment).mock.calls.map((call) => call[1]);

describe("creating a payment", () => {
  // Reset, not clear: an answer queued by a failed test must not reach the next one.
  beforeEach(() => vi.resetAllMocks());

  it("names the amount field by its label alone and describes it with the hint", () => {
    render(<CreatePaymentPanel />);
    const amount = screen.getByRole("textbox", { name: "Сумма платежа" });
    expect(amount).toHaveAccessibleDescription(/в копейках/);
  });

  it("converts the entered amount to kopecks and displays the final payment", async () => {
    vi.mocked(createPayment).mockResolvedValue(payment);
    render(<CreatePaymentPanel />);
    submit();

    expect(await screen.findByTestId("payment-status")).toHaveTextContent("Проведён");
    expect(createPayment).toHaveBeenCalledWith(
      { merchantId: 42, amount: 125050, currency: "RUB" },
      expect.any(String),
      expect.any(AbortSignal),
    );
    expect(screen.getByTestId("payment-id")).toHaveTextContent(payment.id);
  });

  it("shows validation errors without calling the API", async () => {
    render(<CreatePaymentPanel />);
    submit("42", "0");

    expect(await screen.findByRole("alert")).toHaveTextContent("Сумма должна быть больше нуля");
    expect(createPayment).not.toHaveBeenCalled();
  });

  it("polls a pending payment until Payments API returns a final status", async () => {
    vi.useFakeTimers();
    try {
      vi.mocked(createPayment).mockResolvedValue({ ...payment, status: "created" });
      vi.mocked(getPayment).mockResolvedValue(payment);
      render(<CreatePaymentPanel />);
      submit();

      await act(async () => {
        await vi.advanceTimersByTimeAsync(1_000);
      });
      expect(screen.getByTestId("payment-status")).toHaveTextContent("Проведён");
      expect(getPayment).toHaveBeenCalledWith(payment.id, expect.any(AbortSignal));
    } finally {
      vi.useRealTimers();
    }
  });

  it("stops polling at once when the panel goes away, without waiting out the pause", async () => {
    vi.useFakeTimers();
    try {
      vi.mocked(createPayment).mockResolvedValue({ ...payment, status: "created" });
      const { unmount } = render(<CreatePaymentPanel />);
      submit();
      await act(async () => {
        await vi.advanceTimersByTimeAsync(0);
      });

      unmount();
      // The pause was aborted: no timer is left to fire, and no status is asked for afterwards.
      expect(vi.getTimerCount()).toBe(0);
      await vi.advanceTimersByTimeAsync(5_000);
      expect(getPayment).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it("reuses the idempotency key after a network error for the same payment", async () => {
    vi.mocked(createPayment).mockRejectedValueOnce(new Error("Сеть недоступна")).mockResolvedValueOnce(payment);
    render(<CreatePaymentPanel />);
    submit();
    await screen.findByRole("alert");
    submit();

    await screen.findByTestId("payment-card");
    expect(keysSent()[1]).toBe(keysSent()[0]);
  });

  it("reuses the idempotency key after the page is reloaded", async () => {
    vi.mocked(createPayment).mockRejectedValueOnce(new Error("Сеть недоступна")).mockResolvedValueOnce(payment);
    const { unmount } = render(<CreatePaymentPanel />);
    submit();
    await screen.findByRole("alert");

    // F5: the component state is gone, sessionStorage is not.
    unmount();
    render(<CreatePaymentPanel />);
    submit();

    await screen.findByTestId("payment-card");
    expect(keysSent()[1]).toBe(keysSent()[0]);
  });

  it("preserves an unresolved payment across a frontend upgrade", async () => {
    // Written out, not through idempotency.ts: this is what a tab holds from the release before. If this test fails,
    // the storage has changed, and the old data must be moved to the new format.
    sessionStorage.setItem("highload.pending-payments", '{"42:125050:RUB":"key-of-the-old-release"}');
    vi.mocked(createPayment).mockResolvedValueOnce(payment);
    render(<CreatePaymentPanel />);
    fill("42", "1250,50");
    fireEvent.click(screen.getByRole("button", { name: "Повторить попытку" }));

    await screen.findByTestId("payment-card");
    expect(keysSent()).toEqual(["key-of-the-old-release"]);
  });

  it.each([429, 409, 404, 503])("keeps the key through timeout, %i and retry", async (status) => {
    vi.mocked(createPayment)
      .mockRejectedValueOnce(new Error("API не ответил за 15 с."))
      .mockRejectedValueOnce(new ApiError("Rejected", status))
      .mockResolvedValueOnce(payment);
    render(<CreatePaymentPanel />);
    await submitAndSettle();
    await submitAndSettle();
    await submitAndSettle();

    const [lost, rejected, retried] = keysSent();
    expect(rejected).toBe(lost);
    expect(retried).toBe(lost);
  });

  it("keeps the key of A while B is paid: A, B, A", async () => {
    vi.mocked(createPayment)
      .mockRejectedValueOnce(new Error("Сеть недоступна"))
      .mockResolvedValueOnce(payment)
      .mockResolvedValueOnce(payment);
    render(<CreatePaymentPanel />);
    await submitAndSettle("42", "10");
    await submitAndSettle("42", "20");
    await submitAndSettle("42", "10");

    const [a, b, aAgain] = keysSent();
    expect(b).not.toBe(a);
    expect(aAgain).toBe(a);
  });

  it("offers to retry or to pay anew only for the payment whose outcome is unknown", async () => {
    vi.mocked(createPayment).mockRejectedValueOnce(new Error("Сеть недоступна")).mockResolvedValueOnce(payment);
    render(<CreatePaymentPanel />);
    fill("42", "10");
    expect(screen.queryByRole("status")).not.toBeInTheDocument();
    await submitAndSettle("42", "10");
    expect(screen.getByRole("status")).toHaveTextContent("результат неизвестен");

    fill("42", "20");
    expect(screen.queryByRole("status")).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Создать новый платёж" })).not.toBeInTheDocument();

    fill("42", "10");
    fireEvent.click(screen.getByRole("button", { name: "Повторить попытку" }));
    await screen.findByTestId("payment-card");
    expect(keysSent()[1]).toBe(keysSent()[0]);
    expect(await screen.findByRole("button", { name: "Создать платёж" })).toBeEnabled();
    expect(screen.queryByRole("button", { name: "Создать новый платёж" })).not.toBeInTheDocument();
  });

  it("pays anew with a new key, which a later retry then reuses", async () => {
    vi.mocked(createPayment)
      .mockRejectedValueOnce(new Error("Сеть недоступна"))
      .mockRejectedValueOnce(new Error("Сеть недоступна"))
      .mockResolvedValueOnce(payment);
    render(<CreatePaymentPanel />);
    await submitAndSettle();
    fireEvent.click(screen.getByRole("button", { name: "Создать новый платёж" }));
    await vi.waitFor(() => expect(submitButton()).toBeEnabled());
    await submitAndSettle();

    const [first, anew, retried] = keysSent();
    expect(anew).not.toBe(first);
    expect(retried).toBe(anew);
  });

  it("takes a new key after a 422: the old one belongs to another payment", async () => {
    vi.mocked(createPayment).mockRejectedValueOnce(new ApiError("Reused", 422)).mockResolvedValueOnce(payment);
    render(<CreatePaymentPanel />);
    await submitAndSettle();
    await submitAndSettle();

    expect(keysSent()[1]).not.toBe(keysSent()[0]);
  });

  it("takes a new key once the outcome is known", async () => {
    vi.mocked(createPayment)
      .mockRejectedValueOnce(new ApiError("Bad request", 400))
      .mockResolvedValueOnce(payment)
      .mockResolvedValueOnce(payment);
    render(<CreatePaymentPanel />);
    submit();
    await screen.findByRole("alert");
    submit();
    await screen.findByTestId("payment-card");
    submit();
    await vi.waitFor(() => expect(createPayment).toHaveBeenCalledTimes(3));

    const [afterRejection, afterSuccess, next] = keysSent();
    expect(afterSuccess).not.toBe(afterRejection);
    expect(next).not.toBe(afterSuccess);
  });
});
