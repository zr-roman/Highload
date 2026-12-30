import { fireEvent, render, screen } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import LedgerDiagnostics from "./LedgerDiagnostics";

afterEach(() => {
  vi.unstubAllGlobals();
});

it("shows that the newer checks are unavailable on an older Ledger", async () => {
  vi.stubGlobal(
    "fetch",
    vi.fn().mockResolvedValue(
      Response.json({
        ok: true,
        payments: 1,
        mismatchedAccounts: 0,
        unbalancedPayments: 0,
        totalBalance: 0,
      }),
    ),
  );
  render(<LedgerDiagnostics />);
  fireEvent.click(screen.getByRole("button", { name: "Проверить журнал" }));
  expect(await screen.findAllByText("Нет данных в текущей версии Ledger")).toHaveLength(5);
});

it("rejects an invalid posting count instead of displaying it", async () => {
  vi.stubGlobal(
    "fetch",
    vi.fn().mockResolvedValue(
      Response.json({
        ok: false,
        payments: 1,
        mismatchedAccounts: 0,
        unbalancedPayments: 0,
        totalBalance: 0,
        incorrectPostingCounts: "1",
      }),
    ),
  );
  render(<LedgerDiagnostics />);
  fireEvent.click(screen.getByRole("button", { name: "Проверить журнал" }));
  expect(await screen.findByRole("alert")).toHaveTextContent("Не удалось получить результат");
});

it("only scans on request and distinguishes a failed request from inconsistent postings", async () => {
  const fetchLedger = vi
    .fn()
    .mockResolvedValueOnce(new Response("", { status: 503 }))
    .mockResolvedValueOnce(
      Response.json({
        ok: false,
        payments: 21,
        mismatchedAccounts: 2,
        unbalancedPayments: 3,
        totalBalance: -175,
        incorrectPostingCounts: 4,
        wrongSignPayments: 5,
        unprocessedPayments: 7,
        unknownAccounts: 8,
        rejectedEvents: 6,
      }),
    );
  vi.stubGlobal("fetch", fetchLedger);
  render(<LedgerDiagnostics />);
  const button = screen.getByRole("button", { name: "Проверить журнал" });
  expect(fetchLedger).not.toHaveBeenCalled();
  fireEvent.click(button);
  expect(button).toBeDisabled();
  expect(await screen.findByRole("alert")).toHaveTextContent("Не удалось получить результат");
  fireEvent.click(button);
  expect(await screen.findByText("Обнаружены расхождения")).toBeVisible();
  expect(screen.getByText("Платежи с количеством проводок не равным трём").nextElementSibling).toHaveTextContent("4");
  expect(screen.getByText("Платежи с проводкой неверного знака").nextElementSibling).toHaveTextContent("5");
  expect(screen.getByText("Платежи с проводками, но без отметки об обработке").nextElementSibling).toHaveTextContent(
    "7",
  );
  expect(screen.getByText("Счета с неизвестным форматом имени").nextElementSibling).toHaveTextContent("8");
  expect(screen.getByText("Отклонённые события, которые ещё не разобраны").nextElementSibling).toHaveTextContent("6");
  expect(screen.getByText(/-1,75/)).toBeVisible();
  expect(fetchLedger).toHaveBeenLastCalledWith(
    "/invariants",
    expect.objectContaining({ signal: expect.any(AbortSignal) }),
  );
  expect(fetchLedger).toHaveBeenCalledTimes(2);
});
