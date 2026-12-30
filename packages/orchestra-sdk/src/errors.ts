export type OrchestraErrorCode =
  | "orchestra_invalid_endpoint"
  | "orchestra_credential_unavailable"
  | "orchestra_auth_failed"
  | "orchestra_forbidden"
  | "orchestra_not_found"
  | "orchestra_conflict"
  | "orchestra_rate_limited"
  | "orchestra_upstream_error"
  | "orchestra_timeout"
  | "orchestra_response_too_large"
  | "orchestra_empty_response"
  | "orchestra_malformed_response"
  | "orchestra_network_error";

export interface OrchestraProblemDetails {
  type?: string;
  title?: string;
  status?: number;
  detail?: string;
  instance?: string;
  code?: string;
}

export interface OrchestraClientErrorOptions {
  problem?: OrchestraProblemDetails;
  wwwAuthenticate?: string;
  retryAfter?: string;
  dpopNonce?: string;
}

export class OrchestraClientError extends Error {
  readonly code: OrchestraErrorCode;
  readonly status: number;
  readonly problem?: OrchestraProblemDetails;
  readonly wwwAuthenticate?: string;
  readonly retryAfter?: string;
  readonly dpopNonce?: string;

  constructor(
    code: OrchestraErrorCode,
    status: number,
    message?: string,
    options?: OrchestraClientErrorOptions,
  ) {
    super(message ?? code);
    this.name = "OrchestraClientError";
    this.code = code;
    this.status = status;
    if (options?.problem !== undefined) {
      this.problem = options.problem;
    }
    if (options?.wwwAuthenticate !== undefined) {
      this.wwwAuthenticate = options.wwwAuthenticate;
    }
    if (options?.retryAfter !== undefined) {
      this.retryAfter = options.retryAfter;
    }
    if (options?.dpopNonce !== undefined) {
      this.dpopNonce = options.dpopNonce;
    }
  }
}

export function redactBearerToken(value: string, token: string): string {
  if (!token || !value) return value;
  return value.split(token).join("[REDACTED]");
}

export function redactSecrets(value: string, secrets: readonly (string | undefined)[]): string {
  let out = value;
  for (const secret of secrets) {
    if (secret && out) {
      out = out.split(secret).join("[REDACTED]");
    }
  }
  return out;
}

export function parseProblemDetails(
  rawBody: string,
  secrets: readonly (string | undefined)[],
): OrchestraProblemDetails | undefined {
  const trimmed = rawBody.trim();
  if (!trimmed.startsWith("{")) {
    return undefined;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(trimmed);
  } catch {
    return undefined;
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    return undefined;
  }
  const rec = parsed as Record<string, unknown>;
  const problem: OrchestraProblemDetails = {};
  let hasField = false;

  if (typeof rec.type === "string" && rec.type.length > 0) {
    problem.type = redactSecrets(rec.type, secrets);
    hasField = true;
  }
  if (typeof rec.title === "string" && rec.title.length > 0) {
    problem.title = redactSecrets(rec.title, secrets);
    hasField = true;
  }
  if (typeof rec.status === "number" && Number.isInteger(rec.status)) {
    problem.status = rec.status;
    hasField = true;
  }
  if (typeof rec.detail === "string" && rec.detail.length > 0) {
    problem.detail = redactSecrets(rec.detail, secrets);
    hasField = true;
  }
  if (typeof rec.instance === "string" && rec.instance.length > 0) {
    problem.instance = redactSecrets(rec.instance, secrets);
    hasField = true;
  }
  if (typeof rec.code === "string" && rec.code.length > 0) {
    problem.code = redactSecrets(rec.code, secrets);
    hasField = true;
  }

  return hasField ? problem : undefined;
}

export function errorCodeForStatus(status: number): OrchestraErrorCode {
  switch (status) {
    case 401:
      return "orchestra_auth_failed";
    case 403:
      return "orchestra_forbidden";
    case 404:
      return "orchestra_not_found";
    case 409:
      return "orchestra_conflict";
    case 429:
      return "orchestra_rate_limited";
    default:
      return "orchestra_upstream_error";
  }
}

export function buildHttpStatusError(
  response: Response,
  rawBody: string,
  secrets: readonly (string | undefined)[],
): OrchestraClientError {
  const status = response.status;
  const code = errorCodeForStatus(status);
  const problem = parseProblemDetails(rawBody, secrets);

  const rawWWWAuth = response.headers.get("www-authenticate");
  const wwwAuthenticate =
    rawWWWAuth !== null && rawWWWAuth.trim().length > 0
      ? redactSecrets(rawWWWAuth.trim(), secrets)
      : undefined;

  const rawRetryAfter = response.headers.get("retry-after");
  const retryAfter =
    rawRetryAfter !== null && rawRetryAfter.trim().length > 0
      ? rawRetryAfter.trim()
      : undefined;

  const rawDPoPNonce = response.headers.get("dpop-nonce");
  const dpopNonce =
    rawDPoPNonce !== null && rawDPoPNonce.trim().length > 0
      ? rawDPoPNonce.trim()
      : undefined;

  const detail = problem?.detail ?? problem?.title;
  const baseMessage = detail ? `${code} (${status}): ${detail}` : `${code} (${status})`;
  const message = redactSecrets(baseMessage, secrets);

  return new OrchestraClientError(code, status, message, {
    problem,
    wwwAuthenticate,
    retryAfter,
    dpopNonce,
  });
}
