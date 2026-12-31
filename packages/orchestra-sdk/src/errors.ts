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
  code?: string;
  instance?: string;
  [key: string]: unknown;
}

export interface OrchestraClientErrorOptions {
  type?: string;
  title?: string;
  detail?: string;
  problemCode?: string;
  problem?: OrchestraProblemDetails;
  wwwAuthenticate?: string;
  retryAfter?: string;
}

export class OrchestraClientError extends Error {
  readonly code: OrchestraErrorCode;
  readonly status: number;
  readonly type?: string;
  readonly title?: string;
  readonly detail?: string;
  readonly problemCode?: string;
  readonly problem?: OrchestraProblemDetails;
  readonly wwwAuthenticate?: string;
  readonly retryAfter?: string;

  constructor(
    code: OrchestraErrorCode,
    status: number,
    message?: string,
    details?: OrchestraClientErrorOptions,
  ) {
    super(message ?? details?.detail ?? details?.title ?? code);
    this.name = "OrchestraClientError";
    this.code = code;
    this.status = status;
    this.type = details?.type ?? details?.problem?.type;
    this.title = details?.title ?? details?.problem?.title;
    this.detail = details?.detail ?? details?.problem?.detail;
    this.problemCode = details?.problemCode ?? details?.problem?.code;
    this.problem = details?.problem;
    this.wwwAuthenticate = details?.wwwAuthenticate;
    this.retryAfter = details?.retryAfter;
  }
}

export function redactBearerToken(value: string, token: string): string {
  if (!token || !value) return value;
  return value.split(token).join("[REDACTED]");
}

export function redactAllValues(
  value: string,
  redactFn: ((text: string) => string) | undefined,
  ...secrets: (string | undefined)[]
): string {
  let out = redactFn ? redactFn(value) : value;
  for (const secret of secrets) {
    if (secret && secret.length > 0) {
      out = out.split(secret).join("[REDACTED]");
    }
  }
  return out;
}

export async function readBoundedBytes(response: Response, maxBytes: number): Promise<string> {
  const contentLength = response.headers.get("content-length");
  if (contentLength !== null) {
    const parsedLength = Number(contentLength);
    if (Number.isFinite(parsedLength) && parsedLength > maxBytes) {
      throw new OrchestraClientError("orchestra_response_too_large", 503);
    }
  }
  if (!response.body) {
    const text = await response.text();
    if (new TextEncoder().encode(text).byteLength > maxBytes) {
      throw new OrchestraClientError("orchestra_response_too_large", 503);
    }
    return text;
  }
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (value) {
        total += value.byteLength;
        if (total > maxBytes) {
          await reader.cancel().catch(() => undefined);
          throw new OrchestraClientError("orchestra_response_too_large", 503);
        }
        chunks.push(value);
      }
    }
  } finally {
    reader.releaseLock();
  }
  const combined = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    combined.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return new TextDecoder().decode(combined);
}

export function mapStatusToErrorCode(status: number): OrchestraErrorCode {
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

export async function parseErrorResponse(
  response: Response,
  maxBytes: number,
  redactFn: ((text: string) => string) | undefined,
  token: string,
  dpopProof?: string,
): Promise<OrchestraClientError> {
  const code = mapStatusToErrorCode(response.status);
  const wwwAuthRaw = response.headers.get("www-authenticate") ?? undefined;
  const retryAfterRaw = response.headers.get("retry-after") ?? undefined;
  const wwwAuthenticate = wwwAuthRaw
    ? redactAllValues(wwwAuthRaw, redactFn, token, dpopProof)
    : undefined;
  const retryAfter = retryAfterRaw
    ? redactAllValues(retryAfterRaw, redactFn, token, dpopProof)
    : undefined;

  let problem: OrchestraProblemDetails | undefined;
  try {
    const raw = await readBoundedBytes(response, Math.min(maxBytes, 65536));
    if (raw.trim().length > 0) {
      const parsed = JSON.parse(raw) as unknown;
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        const obj = parsed as OrchestraProblemDetails;
        problem = {
          ...obj,
          ...(typeof obj.type === "string"
            ? { type: redactAllValues(obj.type, redactFn, token, dpopProof) }
            : {}),
          ...(typeof obj.title === "string"
            ? { title: redactAllValues(obj.title, redactFn, token, dpopProof) }
            : {}),
          ...(typeof obj.detail === "string"
            ? { detail: redactAllValues(obj.detail, redactFn, token, dpopProof) }
            : {}),
          ...(typeof obj.code === "string"
            ? { code: redactAllValues(obj.code, redactFn, token, dpopProof) }
            : {}),
        };
      }
    }
  } catch {
    // Non-JSON or oversized error body falls back to status-based error message.
  }

  const msg = redactAllValues(
    problem?.detail ?? problem?.title ?? `${code} (${response.status})`,
    redactFn,
    token,
    dpopProof,
  );
  return new OrchestraClientError(code, response.status, msg, {
    problem,
    wwwAuthenticate,
    retryAfter,
  });
}
