/** The few IndexedDB calls the engine needs, as promises. */

const done = (t: IDBTransaction) =>
  new Promise<void>((resolve, reject) => {
    t.oncomplete = () => resolve()
    t.onerror = t.onabort = () => reject(t.error)
  })

const result = <T>(r: IDBRequest<T>) =>
  new Promise<T>((resolve, reject) => {
    r.onsuccess = () => resolve(r.result)
    r.onerror = () => reject(r.error)
  })

/**
 * Opens `name` with one object store per entry of `stores` (keyed by `id`).
 * The database's own version only counts changes of that list: stores that
 * are new are created, those no longer listed deleted, the others keep
 * their rows. `created` runs in the same transaction, with the new ones.
 */
export async function openDb(
  name: string,
  stores: string[],
  created: (t: IDBTransaction, stores: string[]) => void
) {
  const db = await open(name, undefined, stores, created)
  const has = Array.from(db.objectStoreNames)
  if (has.length === stores.length && stores.every((s) => has.includes(s)))
    return db
  const next = db.version + 1
  db.close()
  return open(name, next, stores, created)
}

function open(
  name: string,
  version: number | undefined,
  stores: string[],
  created: (t: IDBTransaction, stores: string[]) => void
) {
  const req = indexedDB.open(name, version)
  req.onupgradeneeded = () => {
    const db = req.result
    const has = Array.from(db.objectStoreNames)
    for (const s of has) if (!stores.includes(s)) db.deleteObjectStore(s)
    const missing = stores.filter((s) => !has.includes(s))
    for (const s of missing) db.createObjectStore(s, { keyPath: "id" })
    created(req.transaction!, missing)
  }
  return new Promise<IDBDatabase>((resolve, reject) => {
    let blocked = false
    // Opened after all, once given up on: let go, or it blocks the next upgrade.
    req.onsuccess = () => (blocked ? req.result.close() : resolve(req.result))
    req.onerror = () => reject(req.error)
    // An older tab without `onversionchange` would hold the upgrade forever.
    req.onblocked = () => {
      blocked = true
      reject(new Error(`${name} is held by another tab`))
    }
  })
}

export const getAll = <T>(db: IDBDatabase, store: string) =>
  result<T[]>(db.transaction(store).objectStore(store).getAll())

/** Runs `fn` in one readwrite transaction over `stores`; resolves on commit. */
export async function write(
  db: IDBDatabase,
  stores: string[],
  fn: (store: (name: string) => IDBObjectStore) => void
) {
  const t = db.transaction(stores, "readwrite")
  fn((name) => t.objectStore(name))
  return done(t)
}

/** Deletes the databases whose name starts with `prefix`, except `keep`. */
export async function deleteOthers(prefix: string, keep: string) {
  // Not in every browser (older Firefox): then nothing is cleaned up.
  const all = (await indexedDB.databases?.()) ?? []
  for (const { name } of all)
    if (name?.startsWith(prefix) && name !== keep)
      indexedDB.deleteDatabase(name)
}
