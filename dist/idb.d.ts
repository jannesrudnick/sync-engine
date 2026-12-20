/** The few IndexedDB calls the engine needs, as promises. */
/**
 * Opens `name` with one object store per entry of `stores` (keyed by `id`).
 * The database's own version only counts changes of that list: stores that
 * are new are created, those no longer listed deleted, the others keep
 * their rows. `created` runs in the same transaction, with the new ones.
 */
export declare function openDb(name: string, stores: string[], created: (t: IDBTransaction, stores: string[]) => void): Promise<IDBDatabase>;
export declare const getAll: <T>(db: IDBDatabase, store: string) => Promise<T[]>;
/** Runs `fn` in one readwrite transaction over `stores`; resolves on commit. */
export declare function write(db: IDBDatabase, stores: string[], fn: (store: (name: string) => IDBObjectStore) => void): Promise<void>;
/** Deletes the databases whose name starts with `prefix`, except `keep`. */
export declare function deleteOthers(prefix: string, keep: string): Promise<void>;
