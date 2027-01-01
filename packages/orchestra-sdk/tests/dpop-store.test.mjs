import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  computeJwkThumbprint,
  createIndexedDBDPoPKeyStore,
  generateDPoPKeyPair,
  generateNonExtractableDPoPKeyPair,
  signDPoPProof,
} from "../dist/index.js";

function createFakeIndexedDB() {
  const databases = new Map();

  function makeRequest(run) {
    const req = { result: undefined, error: null, onsuccess: null, onerror: null };
    queueMicrotask(() => {
      try {
        req.result = run();
        req.onsuccess?.({ target: req });
      } catch (err) {
        req.error = err;
        req.onerror?.({ target: req });
      }
    });
    return req;
  }

  return {
    open(name) {
      const req = {
        result: undefined,
        error: null,
        onupgradeneeded: null,
        onsuccess: null,
        onerror: null,
      };
      queueMicrotask(() => {
        let stores = databases.get(name);
        const isNew = !stores;
        if (!stores) {
          stores = new Map();
          databases.set(name, stores);
        }
        const db = {
          objectStoreNames: {
            contains(storeName) {
              return stores.has(storeName);
            },
          },
          createObjectStore(storeName) {
            if (!stores.has(storeName)) {
              stores.set(storeName, new Map());
            }
            return {};
          },
          transaction(storeName) {
            const tx = { oncomplete: null, onabort: null, onerror: null, error: null };
            const map = stores.get(storeName);
            const scheduleComplete = () => {
              queueMicrotask(() => {
                queueMicrotask(() => tx.oncomplete?.({ target: tx }));
              });
            };
            tx.objectStore = () => ({
              get(key) {
                const r = makeRequest(() => map.get(key));
                scheduleComplete();
                return r;
              },
              put(record) {
                const r = makeRequest(() => {
                  map.set(record.id, { ...record });
                  return record.id;
                });
                scheduleComplete();
                return r;
              },
              delete(key) {
                const r = makeRequest(() => {
                  map.delete(key);
                  return undefined;
                });
                scheduleComplete();
                return r;
              },
              clear() {
                const r = makeRequest(() => {
                  map.clear();
                  return undefined;
                });
                scheduleComplete();
                return r;
              },
            });
            return tx;
          },
          close() {},
        };
        req.result = db;
        if (isNew) {
          req.onupgradeneeded?.({ target: req });
        }
        req.onsuccess?.({ target: req });
      });
      return req;
    },
  };
}

describe("@groeponline/orchestra-sdk non-extractable DPoP & IndexedDB store", () => {
  it("generates non-extractable ES256 keypairs that cannot be exported but sign valid DPoP proofs", async () => {
    const kp = await generateNonExtractableDPoPKeyPair("ES256");
    assert.equal(kp.algorithm, "ES256");
    assert.equal(kp.privateKey.extractable, false);
    assert.equal(kp.publicJwk.kty, "EC");
    assert.equal(kp.publicJwk.crv, "P-256");
    assert.ok(kp.publicJwk.x && kp.publicJwk.y);
    assert.equal(kp.publicJwk.d, undefined);

    await assert.rejects(() => globalThis.crypto.subtle.exportKey("pkcs8", kp.privateKey));
    await assert.rejects(() => globalThis.crypto.subtle.exportKey("jwk", kp.privateKey));

    const proof = await signDPoPProof({
      keyPair: kp,
      method: "GET",
      url: "https://orchestra.example/v1/control/pools",
      accessToken: "tok-non-extractable",
    });
    const parts = proof.split(".");
    assert.equal(parts.length, 3);
    const header = JSON.parse(Buffer.from(parts[0], "base64url").toString("utf8"));
    const sig = Buffer.from(parts[2], "base64url");
    const pubKey = await globalThis.crypto.subtle.importKey(
      "jwk",
      header.jwk,
      { name: "ECDSA", namedCurve: "P-256" },
      false,
      ["verify"],
    );
    const ok = await globalThis.crypto.subtle.verify(
      { name: "ECDSA", hash: "SHA-256" },
      pubKey,
      sig,
      new TextEncoder().encode(`${parts[0]}.${parts[1]}`),
    );
    assert.equal(ok, true);
  });

  it("saves, loads, deduplicates getOrCreate, and clears non-extractable keys in IndexedDB", async () => {
    const fakeIDB = createFakeIndexedDB();
    const store1 = createIndexedDBDPoPKeyStore({ indexedDB: fakeIDB });

    assert.equal(await store1.load(), undefined);

    const [a, b] = await Promise.all([store1.getOrCreate(), store1.getOrCreate()]);
    assert.equal(a.privateKey.extractable, false);
    assert.equal(await computeJwkThumbprint(a.publicJwk), await computeJwkThumbprint(b.publicJwk));

    // Simulate page reload with a new store instance over the same IndexedDB.
    const store2 = createIndexedDBDPoPKeyStore({ indexedDB: fakeIDB });
    const reloaded = await store2.load();
    assert.ok(reloaded);
    assert.equal(reloaded.privateKey.extractable, false);
    assert.equal(await computeJwkThumbprint(reloaded.publicJwk), await computeJwkThumbprint(a.publicJwk));

    // Explicit save & clear for secondary key ID.
    const secondary = await generateNonExtractableDPoPKeyPair("ES256");
    await store2.save(secondary, "secondary");
    const loadedSecondary = await store2.load("secondary");
    assert.ok(loadedSecondary);
    assert.equal(
      await computeJwkThumbprint(loadedSecondary.publicJwk),
      await computeJwkThumbprint(secondary.publicJwk),
    );

    await store2.clear("secondary");
    assert.equal(await store2.load("secondary"), undefined);
    assert.ok(await store2.load());

    await store2.clear("*");
    assert.equal(await store2.load(), undefined);
  });

  it("refuses to persist extractable DPoP private keys in IndexedDB", async () => {
    const fakeIDB = createFakeIndexedDB();
    const store = createIndexedDBDPoPKeyStore({ indexedDB: fakeIDB });
    const extractableKey = await generateDPoPKeyPair("ES256", { extractable: true });
    assert.equal(extractableKey.privateKey.extractable, true);
    await assert.rejects(() => store.save(extractableKey), /refusing to store extractable/);
  });
});
