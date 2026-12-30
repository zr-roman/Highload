import { expect, it, vi } from "vitest";
import { hasPendingAttempt, idempotencyKeyFor, settleIdempotencyKey } from "./idempotency";

it("gives the same payment the same key until its outcome is known", () => {
  const first = idempotencyKeyFor("42:125050:RUB");
  expect(idempotencyKeyFor("42:125050:RUB")).toBe(first);
  expect(idempotencyKeyFor("42:999:RUB")).not.toBe(first);

  settleIdempotencyKey("42:125050:RUB");
  expect(idempotencyKeyFor("42:125050:RUB")).not.toBe(first);
});

it("keeps the key of one payment while another is created and settled", () => {
  const a = idempotencyKeyFor("42:100:RUB");
  const b = idempotencyKeyFor("42:200:RUB");
  expect(b).not.toBe(a);

  settleIdempotencyKey("42:200:RUB");
  expect(hasPendingAttempt("42:200:RUB")).toBe(false);
  expect(hasPendingAttempt("42:100:RUB")).toBe(true);
  expect(idempotencyKeyFor("42:100:RUB")).toBe(a);
});

it("trusts memory over what the storage kept from before a failed write", () => {
  idempotencyKeyFor("42:300:RUB");
  const setItem = vi.spyOn(Storage.prototype, "setItem").mockImplementation(() => {
    throw new Error("quota");
  });

  const key = idempotencyKeyFor("42:400:RUB");
  expect(idempotencyKeyFor("42:400:RUB")).toBe(key);

  setItem.mockRestore();
  settleIdempotencyKey("42:300:RUB");
  expect(idempotencyKeyFor("42:400:RUB")).toBe(key);
});

it("keeps the key across a reload of the page", async () => {
  const before = idempotencyKeyFor("42:125050:RUB");

  // A fresh copy of the module, as after F5: its memory is empty, sessionStorage is not.
  vi.resetModules();
  const reloaded = await import("./idempotency");
  expect(reloaded.idempotencyKeyFor("42:125050:RUB")).toBe(before);
});

it("works on memory when storage is unavailable", () => {
  vi.spyOn(Storage.prototype, "getItem").mockImplementation(() => {
    throw new Error("blocked");
  });
  vi.spyOn(Storage.prototype, "setItem").mockImplementation(() => {
    throw new Error("blocked");
  });

  const key = idempotencyKeyFor("7:100:RUB");
  expect(idempotencyKeyFor("7:100:RUB")).toBe(key);
});
