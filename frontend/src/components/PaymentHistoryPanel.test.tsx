import { fireEvent, render, screen } from "@testing-library/react";
import { beforeEach, expect, it, vi } from "vitest";
import { ApiError, getPaymentHistory } from "../api";
import { PaymentHistoryPanel } from "./PaymentHistoryPanel";

vi.mock("../api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api")>()),
  getPaymentHistory: vi.fn(),
}));

const payment = {
  id: "0193a0a0-0000-7000-8000-000000000001",
  merchantId: 42,
  amount: 12500,
  currency: "RUB",
  fee: 250,
  status: "captured" as const,
  createdAt: "2026-01-01T12:00:00Z",
};

beforeEach(() => vi.clearAllMocks());

it("searches with filters and uses the submitted query for the next page", async () => {
  vi.mocked(getPaymentHistory)
    .mockResolvedValueOnce({ items: [payment], nextCursor: "next" })
    .mockResolvedValueOnce({ items: [{ ...payment, id: "second", status: "declined" }], nextCursor: null });
  render(<PaymentHistoryPanel />);
  fireEvent.change(screen.getByLabelText("ID продавца"), { target: { value: "42" } });
  fireEvent.change(screen.getByLabelText("Статус"), { target: { value: "captured" } });
  fireEvent.change(screen.getByLabelText("Создан с"), { target: { value: "2026-01-01T10:00" } });
  fireEvent.change(screen.getByLabelText("Создан до, не включая"), { target: { value: "2026-01-02T10:00" } });
  fireEvent.click(screen.getByRole("button", { name: "Показать историю" }));
  expect(await screen.findByText(payment.id)).toBeInTheDocument();
  expect(screen.getByText("Проведён", { selector: "td" })).toBeInTheDocument();
  const submitted = vi.mocked(getPaymentHistory).mock.calls[0][0];
  expect(submitted).toEqual({
    merchantId: 42,
    status: "captured",
    from: new Date("2026-01-01T10:00").toISOString(),
    to: new Date("2026-01-02T10:00").toISOString(),
  });
  fireEvent.change(screen.getByLabelText("ID продавца"), { target: { value: "99" } });
  fireEvent.click(screen.getByRole("button", { name: "Следующая страница" }));
  expect(await screen.findByText("second")).toBeInTheDocument();
  expect(getPaymentHistory).toHaveBeenLastCalledWith(submitted, "next", expect.any(AbortSignal));
  expect(screen.queryByRole("button", { name: "Следующая страница" })).not.toBeInTheDocument();
});

it("validates the merchant and date interval before sending a request", () => {
  render(<PaymentHistoryPanel />);
  fireEvent.change(screen.getByLabelText("ID продавца"), { target: { value: "0" } });
  fireEvent.click(screen.getByRole("button", { name: "Показать историю" }));
  expect(screen.getByRole("alert")).toHaveTextContent("положительным");
  fireEvent.change(screen.getByLabelText("ID продавца"), { target: { value: "42" } });
  fireEvent.change(screen.getByLabelText("Создан с"), { target: { value: "2026-01-02T10:00" } });
  fireEvent.change(screen.getByLabelText("Создан до, не включая"), { target: { value: "2026-01-01T10:00" } });
  fireEvent.click(screen.getByRole("button", { name: "Показать историю" }));
  expect(screen.getByRole("alert")).toHaveTextContent("должна быть позже");
  expect(getPaymentHistory).not.toHaveBeenCalled();
});

it("shows empty results and API errors on a new search", async () => {
  vi.mocked(getPaymentHistory)
    .mockResolvedValueOnce({ items: [], nextCursor: null })
    .mockRejectedValueOnce(new ApiError("offline", 503));
  render(<PaymentHistoryPanel />);
  fireEvent.change(screen.getByLabelText("ID продавца"), { target: { value: "42" } });
  fireEvent.click(screen.getByRole("button", { name: "Показать историю" }));
  expect(await screen.findByText("Завершённые платежи не найдены.")).toBeInTheDocument();
  fireEvent.click(screen.getByRole("button", { name: "Показать историю" }));
  expect(await screen.findByRole("alert")).toHaveTextContent("временно");
});
