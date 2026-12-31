import { OrchestraClientError } from "./errors.js";

export type OrchestraMutationMethod = "POST" | "PUT" | "DELETE" | "PATCH";

export interface OrchestraMutationOptions {
  timeoutMs?: number;
  headers?: Record<string, string>;
  query?: Record<string, string | number | boolean | undefined>;
  body?: unknown;
  idempotencyKey?: string;
  ifMatch?: string;
  ifNoneMatch?: string;
  pathParams?: Record<string, string>;
}

const MUTATION_METHODS = new Set<OrchestraMutationMethod>(["POST", "PUT", "DELETE", "PATCH"]);
const TEMPLATE_PARAM_PATTERN = /\{([^}]+)\}/g;
const TOKEN_PATTERN = /^[\x21-\x7e]{1,8192}$/;

export function normalizeMutationMethod(method: string): OrchestraMutationMethod {
  const upper = typeof method === "string" ? method.toUpperCase() : "";
  if (!MUTATION_METHODS.has(upper as OrchestraMutationMethod)) {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 400, `unsupported mutation method "${method}"`);
  }
  return upper as OrchestraMutationMethod;
}

function hasWhitespaceOrControlChar(value: string): boolean {
  if (/\s/.test(value)) {
    return true;
  }
  for (let i = 0; i < value.length; i += 1) {
    const code = value.charCodeAt(i);
    if (code <= 0x1f || code === 0x7f) {
      return true;
    }
  }
  return false;
}

export function resolveMutationPath(path: string, pathParams?: Record<string, string>): string {
  if (typeof path !== "string" || !path.startsWith("/") || path.includes("://")) {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 400, "invalid request path");
  }
  if (hasWhitespaceOrControlChar(path)) {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 400, "invalid request path");
  }
  const resolved = path.replace(TEMPLATE_PARAM_PATTERN, (_match, rawName: string) => {
    const value = pathParams?.[rawName];
    if (typeof value !== "string" || value.trim().length === 0) {
      throw new OrchestraClientError(
        "orchestra_invalid_endpoint",
        400,
        `unresolved path template parameter "{${rawName}}"`,
      );
    }
    return encodeURIComponent(value);
  });
  if (resolved.includes("{") || resolved.includes("}")) {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 400, "malformed path template");
  }
  const segments = resolved.split("?")[0]?.split("/") ?? [];
  if (segments.some((seg) => seg === "..")) {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 400, "path traversal not allowed");
  }
  return resolved;
}

function hasHeaderCaseInsensitive(headers: Record<string, string> | undefined, target: string): boolean {
  if (!headers) return false;
  const lower = target.toLowerCase();
  return Object.keys(headers).some((key) => key.toLowerCase() === lower);
}

export function resolveMutationIdempotencyKey(
  explicitKey: string | undefined,
  headers: Record<string, string> | undefined,
): string | undefined {
  if (explicitKey !== undefined) {
    if (typeof explicitKey !== "string" || !TOKEN_PATTERN.test(explicitKey)) {
      throw new OrchestraClientError("orchestra_invalid_endpoint", 400, "invalid Idempotency-Key");
    }
    return explicitKey;
  }
  if (hasHeaderCaseInsensitive(headers, "idempotency-key")) {
    return undefined;
  }
  return globalThis.crypto.randomUUID();
}
