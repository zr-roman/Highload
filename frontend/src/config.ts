const localDefaults = {
  paymentsApiUrl: "",
  ledgerApiUrl: "",
};

const defaultApiUrl = import.meta.env.DEV ? null : window.location.origin;

function trimTrailingSlashes(value: string): string {
  let end = value.length;
  while (end > 0 && value[end - 1] === "/") end--;
  return value.slice(0, end);
}

export const appConfig = {
  paymentsApiUrl: trimTrailingSlashes(
    import.meta.env.VITE_PAYMENTS_API_URL || defaultApiUrl || localDefaults.paymentsApiUrl,
  ),
  ledgerApiUrl: trimTrailingSlashes(import.meta.env.VITE_LEDGER_API_URL || defaultApiUrl || localDefaults.ledgerApiUrl),
  historyApiUrl: trimTrailingSlashes(import.meta.env.VITE_HISTORY_API_URL || defaultApiUrl || ""),
  apiProxyTarget: trimTrailingSlashes(import.meta.env.VITE_API_PROXY_TARGET || "http://localhost:8080"),
};
