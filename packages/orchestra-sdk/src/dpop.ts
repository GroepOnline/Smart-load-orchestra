export interface OrchestraDPoPProofInput {
  method: string;
  url: string;
  accessToken: string;
  nonce?: string;
}

export interface OrchestraDPoPConfig {
  signProof: (input: OrchestraDPoPProofInput) => Promise<string> | string;
}

export function normalizeDPoPHtu(rawUrl: string): string {
  const parsed = new URL(rawUrl);
  const pathname = parsed.pathname.length > 0 ? parsed.pathname : "/";
  return `${parsed.origin}${pathname}`;
}

function skipSpaces(s: string, index: number): number {
  let i = index;
  while (i < s.length && (s[i] === " " || s[i] === "\t")) {
    i++;
  }
  return i;
}

function skipDelims(s: string, index: number): number {
  let i = index;
  while (i < s.length && (s[i] === " " || s[i] === "\t" || s[i] === ",")) {
    i++;
  }
  return i;
}

function readToken(s: string, index: number): [string, number] {
  let i = index;
  while (i < s.length && s[i] !== " " && s[i] !== "\t" && s[i] !== "=" && s[i] !== ",") {
    i++;
  }
  return [s.slice(index, i), i];
}

function readQuoted(s: string, index: number): [string, number] {
  let i = index + 1;
  let out = "";
  while (i < s.length && s[i] !== '"') {
    if (s[i] === "\\" && i + 1 < s.length) {
      i++;
    }
    out += s[i] ?? "";
    i++;
  }
  if (i < s.length && s[i] === '"') {
    i++;
  }
  return [out, i];
}

function readParamValue(s: string, index: number): [string, number] {
  const i = skipSpaces(s, index);
  if (i < s.length && s[i] === '"') {
    return readQuoted(s, i);
  }
  let end = i;
  while (end < s.length && s[end] !== "," && s[end] !== " " && s[end] !== "\t") {
    end++;
  }
  return [s.slice(i, end), end];
}

export function isDPoPNonceChallengeHeader(headerValue: string): boolean {
  let scheme = "";
  let i = 0;
  while (i < headerValue.length) {
    i = skipDelims(headerValue, i);
    if (i >= headerValue.length) {
      break;
    }
    const [tok, next] = readToken(headerValue, i);
    i = skipSpaces(headerValue, next);
    if (i >= headerValue.length || headerValue[i] !== "=") {
      scheme = tok;
      continue;
    }
    const [val, afterVal] = readParamValue(headerValue, i + 1);
    i = afterVal;
    if (
      scheme.toLowerCase() === "dpop" &&
      tok.toLowerCase() === "error" &&
      val === "use_dpop_nonce"
    ) {
      return true;
    }
  }
  return false;
}

export function extractDPoPNonceChallenge(
  wwwAuthenticate: string | undefined,
  dpopNonce: string | undefined,
): string | undefined {
  const nonce = dpopNonce?.trim();
  if (!nonce || !wwwAuthenticate) {
    return undefined;
  }
  return isDPoPNonceChallengeHeader(wwwAuthenticate) ? nonce : undefined;
}
