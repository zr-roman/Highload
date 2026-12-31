/**
 * The Idempotency-Keys of payments whose outcome is not known yet, kept in sessionStorage: a lost response followed
 * by F5 and the same payment entered again must reuse the key, or Payments API takes it for a new payment.
 * One key per payment, not one in all: paying B while the outcome of A is unknown must not lose the key of A.
 * sessionStorage, not localStorage: one tab, gone with it, and tabs opened separately do not share an attempt.
 * A duplicated tab starts with a copy of the keys, and they are kept on purpose: a retry from it returns the same
 * payment, while a new key there could pay twice. The copies do not sync, so one may offer to retry a settled payment.
 * Storage can be missing or throw (private mode, blocked site data); then the keys live in memory only.
 *
 * The name and the format outlive a release: a tab opened before it still holds the old ones after F5. Changing either
 * without moving the old data loses the keys, and a payment sent again may become a second one.
 */
const STORAGE_KEY = "highload.pending-payments";

/** The fingerprint of a payment (merchant, amount, currency) to its key. */
type PendingKeys = ReadonlyMap<string, string>;

let inMemory: PendingKeys = new Map();
/** The last write did not reach the storage: what it holds is older than the memory. */
let storageFailed = false;

function read(): PendingKeys {
  if (storageFailed) return inMemory;
  try {
    const parsed: unknown = JSON.parse(sessionStorage.getItem(STORAGE_KEY) ?? "{}");
    if (parsed && typeof parsed === "object")
      return new Map(Object.entries(parsed).filter((entry): entry is [string, string] => typeof entry[1] === "string"));
  } catch {
    // Unavailable or corrupted storage: fall back to memory.
  }
  return inMemory;
}

function write(keys: PendingKeys): void {
  inMemory = keys;
  try {
    sessionStorage.setItem(STORAGE_KEY, JSON.stringify(Object.fromEntries(keys)));
    storageFailed = false;
  } catch {
    storageFailed = true;
  }
}

/** This payment was sent and its outcome is not known: it may exist already. */
export function hasPendingAttempt(fingerprint: string): boolean {
  return read().has(fingerprint);
}

/** The key for this payment: the pending one if the same payment is sent again, a new one otherwise. */
export function idempotencyKeyFor(fingerprint: string): string {
  const keys = read();
  const pending = keys.get(fingerprint);
  if (pending) return pending;
  const key = crypto.randomUUID();
  write(new Map(keys).set(fingerprint, key));
  return key;
}

/** The outcome of this payment is known: the next one like it gets a new key. The other pending keys stay. */
export function settleIdempotencyKey(fingerprint: string): void {
  const keys = new Map(read());
  keys.delete(fingerprint);
  write(keys);
}
