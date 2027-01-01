import { type DPoPAlgorithm, type DPoPKeyPair, generateNonExtractableDPoPKeyPair } from "./dpop.js";

export const DEFAULT_DPOP_DB_NAME = "orchestra-sdk-dpop";
export const DEFAULT_DPOP_STORE_NAME = "dpop_keys";
export const DEFAULT_DPOP_KEY_ID = "default";

export interface DPoPKeyStore {
  load(keyId?: string): Promise<DPoPKeyPair | undefined>;
  save(keyPair: DPoPKeyPair, keyId?: string): Promise<void>;
  getOrCreate(keyId?: string): Promise<DPoPKeyPair>;
  clear(keyId?: string): Promise<void>;
}

export interface IndexedDBDPoPKeyStoreOptions {
  dbName?: string;
  storeName?: string;
  defaultKeyId?: string;
  algorithm?: DPoPAlgorithm;
  indexedDB?: IDBFactory;
  now?: () => Date;
}

interface StoredDPoPKeyRecord {
  id: string;
  algorithm: DPoPAlgorithm;
  privateKey: CryptoKey;
  publicJwk: JsonWebKey;
  createdAtMs: number;
}

function isValidStoredRecord(value: unknown): value is StoredDPoPKeyRecord {
  if (!value || typeof value !== "object") return false;
  const rec = value as Partial<StoredDPoPKeyRecord>;
  if (rec.algorithm !== "ES256" && rec.algorithm !== "EdDSA") return false;
  if (!rec.privateKey || typeof rec.privateKey !== "object") return false;
  if ((rec.privateKey as CryptoKey).extractable !== false) return false;
  if (!rec.publicJwk || typeof rec.publicJwk !== "object") return false;
  return true;
}

function requestToPromise<T>(request: IDBRequest<T>): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error ?? new Error("dpop-store: IndexedDB request failed"));
  });
}

function transactionDone(tx: IDBTransaction): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    tx.oncomplete = () => resolve();
    tx.onabort = () => reject(tx.error ?? new Error("dpop-store: IndexedDB transaction aborted"));
    tx.onerror = () => reject(tx.error ?? new Error("dpop-store: IndexedDB transaction failed"));
  });
}

function openDatabase(factory: IDBFactory, dbName: string, storeName: string): Promise<IDBDatabase> {
  return new Promise<IDBDatabase>((resolve, reject) => {
    const req = factory.open(dbName, 1);
    req.onupgradeneeded = () => {
      const db = req.result;
      if (!db.objectStoreNames.contains(storeName)) {
        db.createObjectStore(storeName, { keyPath: "id" });
      }
    };
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error ?? new Error("dpop-store: failed to open IndexedDB"));
  });
}

export function createIndexedDBDPoPKeyStore(options: IndexedDBDPoPKeyStoreOptions = {}): DPoPKeyStore {
  const dbName = options.dbName?.trim() || DEFAULT_DPOP_DB_NAME;
  const storeName = options.storeName?.trim() || DEFAULT_DPOP_STORE_NAME;
  const defaultKeyId = options.defaultKeyId?.trim() || DEFAULT_DPOP_KEY_ID;
  const algorithm: DPoPAlgorithm = options.algorithm ?? "ES256";
  const nowFn = options.now ?? (() => new Date());
  const inFlightCreate = new Map<string, Promise<DPoPKeyPair>>();

  function resolveFactory(): IDBFactory {
    const factory = options.indexedDB ?? globalThis.indexedDB;
    if (!factory || typeof factory.open !== "function") {
      throw new Error("dpop-store: IndexedDB is unavailable in this environment");
    }
    return factory;
  }

  function resolveKeyId(keyId?: string): string {
    const trimmed = keyId?.trim();
    return trimmed && trimmed.length > 0 ? trimmed : defaultKeyId;
  }

  async function withStore<T>(mode: IDBTransactionMode, fn: (store: IDBObjectStore) => Promise<T>): Promise<T> {
    const db = await openDatabase(resolveFactory(), dbName, storeName);
    try {
      const tx = db.transaction(storeName, mode);
      const store = tx.objectStore(storeName);
      const done = transactionDone(tx);
      const result = await fn(store);
      await done;
      return result;
    } finally {
      db.close();
    }
  }

  async function load(keyId?: string): Promise<DPoPKeyPair | undefined> {
    const id = resolveKeyId(keyId);
    const record = await withStore("readonly", (store) => requestToPromise(store.get(id)));
    if (!isValidStoredRecord(record)) {
      return undefined;
    }
    return {
      algorithm: record.algorithm,
      privateKey: record.privateKey,
      publicJwk: { ...record.publicJwk },
    };
  }

  async function save(keyPair: DPoPKeyPair, keyId?: string): Promise<void> {
    if (keyPair?.privateKey?.extractable !== false) {
      throw new Error("dpop-store: refusing to store extractable DPoP private key");
    }
    const id = resolveKeyId(keyId);
    const record: StoredDPoPKeyRecord = {
      id,
      algorithm: keyPair.algorithm,
      privateKey: keyPair.privateKey,
      publicJwk: { ...keyPair.publicJwk },
      createdAtMs: nowFn().getTime(),
    };
    await withStore("readwrite", async (store) => {
      await requestToPromise(store.put(record));
    });
  }

  async function getOrCreate(keyId?: string): Promise<DPoPKeyPair> {
    const id = resolveKeyId(keyId);
    const pending = inFlightCreate.get(id);
    if (pending) return pending;

    const promise = (async () => {
      const existing = await load(id);
      if (existing) return existing;
      const generated = await generateNonExtractableDPoPKeyPair(algorithm);
      await save(generated, id);
      return generated;
    })().finally(() => {
      inFlightCreate.delete(id);
    });
    inFlightCreate.set(id, promise);
    return promise;
  }

  async function clear(keyId?: string): Promise<void> {
    if (keyId === "*") {
      await withStore("readwrite", async (store) => {
        await requestToPromise(store.clear());
      });
      return;
    }
    const id = resolveKeyId(keyId);
    await withStore("readwrite", async (store) => {
      await requestToPromise(store.delete(id));
    });
  }

  return { load, save, getOrCreate, clear };
}
