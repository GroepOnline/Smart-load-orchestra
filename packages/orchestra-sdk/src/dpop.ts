export type DPoPAlgorithm = "ES256" | "EdDSA";

export interface OrchestraDPoPProofInput {
  method: string;
  url: string;
  accessToken: string;
  nonce?: string;
}

export interface OrchestraDPoPConfig {
  signProof: (input: OrchestraDPoPProofInput) => Promise<string> | string;
}

export interface DPoPKeyPair {
  readonly algorithm: DPoPAlgorithm;
  readonly privateKey: CryptoKey;
  readonly publicJwk: JsonWebKey;
}

export interface SignDPoPProofOptions {
  keyPair: DPoPKeyPair;
  method: string;
  url: string;
  accessToken?: string;
  nonce?: string;
  now?: Date;
}

const textEncoder = new TextEncoder();

export function base64UrlEncode(bytes: Uint8Array): string {
  let binary = "";
  for (const b of bytes) {
    binary += String.fromCharCode(b);
  }
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
}

function base64Decode(raw: string): Uint8Array {
  const binary = atob(raw);
  const out = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i += 1) {
    out[i] = binary.charCodeAt(i);
  }
  return out;
}

function randomJtiHex(): string {
  const bytes = new Uint8Array(16);
  globalThis.crypto.getRandomValues(bytes);
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

function toPublicJwk(jwk: JsonWebKey, algorithm: DPoPAlgorithm): JsonWebKey {
  if (algorithm === "ES256") {
    if (jwk.kty !== "EC" || jwk.crv !== "P-256" || !jwk.x || !jwk.y) {
      throw new Error("dpop: expected EC P-256 key for ES256");
    }
    return { kty: "EC", crv: "P-256", x: jwk.x, y: jwk.y, alg: "ES256" };
  }
  if (jwk.kty !== "OKP" || jwk.crv !== "Ed25519" || !jwk.x) {
    throw new Error("dpop: expected OKP Ed25519 key for EdDSA");
  }
  return { kty: "OKP", crv: "Ed25519", x: jwk.x, alg: "EdDSA" };
}

export interface GenerateDPoPKeyPairOptions {
  extractable?: boolean;
}

export async function generateDPoPKeyPair(
  algorithm: DPoPAlgorithm = "ES256",
  options?: GenerateDPoPKeyPairOptions,
): Promise<DPoPKeyPair> {
  const subtle = globalThis.crypto.subtle;
  const extractable = options?.extractable ?? true;
  const genParams =
    algorithm === "ES256"
      ? ({ name: "ECDSA", namedCurve: "P-256" } as EcKeyGenParams)
      : ({ name: "Ed25519" } as AlgorithmIdentifier);
  const generated = (await subtle.generateKey(genParams, extractable, ["sign", "verify"])) as CryptoKeyPair;
  const exported = await subtle.exportKey("jwk", generated.publicKey);
  return {
    algorithm,
    privateKey: generated.privateKey,
    publicJwk: toPublicJwk(exported, algorithm),
  };
}

export async function generateNonExtractableDPoPKeyPair(algorithm: DPoPAlgorithm = "ES256"): Promise<DPoPKeyPair> {
  return generateDPoPKeyPair(algorithm, { extractable: false });
}

function parsePkcs8Pem(pem: string): Uint8Array {
  const match = pem.match(/-----BEGIN PRIVATE KEY-----([\s\S]+?)-----END PRIVATE KEY-----/);
  if (!match?.[1]) {
    throw new Error("dpop: private key must be PKCS#8 PEM (BEGIN PRIVATE KEY)");
  }
  const b64 = match[1].replace(/\s+/g, "");
  return base64Decode(b64);
}

async function importWithAlgorithm(pkcs8: Uint8Array, algorithm: DPoPAlgorithm): Promise<DPoPKeyPair> {
  const subtle = globalThis.crypto.subtle;
  const importParams =
    algorithm === "ES256"
      ? ({ name: "ECDSA", namedCurve: "P-256" } as EcKeyImportParams)
      : ({ name: "Ed25519" } as AlgorithmIdentifier);
  const privateKey = await subtle.importKey("pkcs8", pkcs8, importParams, true, ["sign"]);
  const exported = await subtle.exportKey("jwk", privateKey);
  return {
    algorithm,
    privateKey,
    publicJwk: toPublicJwk(exported, algorithm),
  };
}

export async function importDPoPPrivateKeyPem(pem: string, algorithm?: DPoPAlgorithm): Promise<DPoPKeyPair> {
  const pkcs8 = parsePkcs8Pem(pem);
  if (algorithm) {
    return importWithAlgorithm(pkcs8, algorithm);
  }
  try {
    return await importWithAlgorithm(pkcs8, "EdDSA");
  } catch {
    return importWithAlgorithm(pkcs8, "ES256");
  }
}

export function normalizeDPoPHTU(rawUrl: string): string {
  const parsed = new URL(rawUrl.trim());
  const scheme = parsed.protocol.toLowerCase();
  if (scheme !== "http:" && scheme !== "https:") {
    throw new Error("dpop: htu requires an http or https URL");
  }
  let host = parsed.hostname.toLowerCase();
  if (host.includes(":") && !host.startsWith("[")) {
    host = `[${host}]`;
  }
  const port = parsed.port;
  const isDefaultPort = (scheme === "https:" && port === "443") || (scheme === "http:" && port === "80");
  const authority = port && !isDefaultPort ? `${host}:${port}` : host;
  const pathname = parsed.pathname || "/";
  return `${scheme}//${authority}${pathname}`;
}

export async function computeAccessTokenHash(accessToken: string): Promise<string> {
  const digest = await globalThis.crypto.subtle.digest("SHA-256", textEncoder.encode(accessToken));
  return base64UrlEncode(new Uint8Array(digest));
}

export async function computeJwkThumbprint(publicJwk: JsonWebKey): Promise<string> {
  let canonical: string;
  if (publicJwk.kty === "EC" && publicJwk.crv === "P-256" && publicJwk.x && publicJwk.y) {
    canonical = JSON.stringify({ crv: "P-256", kty: "EC", x: publicJwk.x, y: publicJwk.y });
  } else if (publicJwk.kty === "OKP" && publicJwk.crv === "Ed25519" && publicJwk.x) {
    canonical = JSON.stringify({ crv: "Ed25519", kty: "OKP", x: publicJwk.x });
  } else {
    throw new Error("dpop: unsupported JWK for thumbprint (want EC P-256 or OKP Ed25519)");
  }
  const digest = await globalThis.crypto.subtle.digest("SHA-256", textEncoder.encode(canonical));
  return base64UrlEncode(new Uint8Array(digest));
}

export async function signJwtWithKeyPair(
  keyPair: DPoPKeyPair,
  header: Record<string, unknown>,
  payload: Record<string, unknown>,
): Promise<string> {
  const encodedHeader = base64UrlEncode(textEncoder.encode(JSON.stringify(header)));
  const encodedPayload = base64UrlEncode(textEncoder.encode(JSON.stringify(payload)));
  const signingInput = `${encodedHeader}.${encodedPayload}`;
  const signParams =
    keyPair.algorithm === "ES256"
      ? ({ name: "ECDSA", hash: "SHA-256" } as EcdsaParams)
      : ({ name: "Ed25519" } as AlgorithmIdentifier);
  const sig = await globalThis.crypto.subtle.sign(signParams, keyPair.privateKey, textEncoder.encode(signingInput));
  return `${signingInput}.${base64UrlEncode(new Uint8Array(sig))}`;
}

export async function signDPoPProof(options: SignDPoPProofOptions): Promise<string> {
  const method = options.method.trim().toUpperCase();
  if (!method) {
    throw new Error("dpop: HTTP method is required");
  }
  const htu = normalizeDPoPHTU(options.url);
  const iat = Math.floor((options.now ?? new Date()).getTime() / 1000);
  const payload: Record<string, unknown> = {
    jti: randomJtiHex(),
    htm: method,
    htu,
    iat,
  };
  const trimmedToken = options.accessToken?.trim();
  if (trimmedToken) {
    payload.ath = await computeAccessTokenHash(trimmedToken);
  }
  const trimmedNonce = options.nonce?.trim();
  if (trimmedNonce) {
    payload.nonce = trimmedNonce;
  }
  const header: Record<string, unknown> = {
    typ: "dpop+jwt",
    alg: options.keyPair.algorithm,
    jwk: options.keyPair.publicJwk,
  };
  return signJwtWithKeyPair(options.keyPair, header, payload);
}

export function parseDPoPNonceChallenge(
  wwwAuthenticate: string | null,
  dpopNonceHeader: string | null,
): string | undefined {
  const nonce = dpopNonceHeader?.trim();
  if (!nonce || !wwwAuthenticate) {
    return undefined;
  }
  const normalized = wwwAuthenticate.toLowerCase();
  if (
    normalized.includes("dpop") &&
    (normalized.includes('error="use_dpop_nonce"') || normalized.includes("error=use_dpop_nonce"))
  ) {
    return nonce;
  }
  return undefined;
}
