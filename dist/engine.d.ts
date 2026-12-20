import { type Draft, type Edit } from "./draft";
import { Pool, type SyncAction } from "./pool";
import type { Change, FieldsOf, ModelName, MutationArgs, MutationName, QuerySpec, Row, RowOf } from "./types";
/**
 * A sync engine after Linear's (see README.md):
 *
 * - All of a user's rows live in the object pool and in IndexedDB. A start
 *   renders from IndexedDB at once and catches up from the last sync id it
 *   has; only the very first start (or a new schema) waits for a bootstrap.
 * - The server numbers every change (`sync_actions`). Realtime pokes the
 *   engine, which fetches everything after its last sync id, in order.
 * - Edits are transactions: their changes show in the pool in the same
 *   tick, they are stored in IndexedDB and sent in batches, in order. A
 *   failed one is rolled back; a confirmed one stays laid over the pool
 *   until the sync action carrying its effect has arrived, so nothing
 *   flickers back. Transactions survive a reload or a lost connection and
 *   are sent later; a tab sends its own, and those of tabs that were closed.
 *
 * - Lazy models are not bootstrapped: queries (`queryRows`) load the rows
 *   a screen needs from a server view. Sync actions keep the loaded rows
 *   current and never bring others; a server that leaves them out of the
 *   delta names the model (`DeltaPage.changed`), and the shown queries of
 *   it are fetched again.
 * - An ordinary model may be partial too: the server bootstraps and sends
 *   the rows the app works with, and a query loads any other one.
 * - A new version of the app that syncs other columns loads only the models
 *   that changed (`signatures`); unsent edits survive it.
 *
 * This file knows nothing of the app: the models and how to talk to the
 * server come in through `EngineConfig`.
 */
/** What the engine needs from the app. */
export type EngineConfig = {
    /** IndexedDB name; one database per user. */
    name: string;
    /**
     * Bump to load every model again, when it is not about columns (other
     * rows became readable). Unsent edits stay.
     */
    schemaVersion: number;
    /**
     * Per model what its cached rows depend on, e.g. its columns
     * (`supabaseSource` gives them). A model whose signature differs from the
     * one its cache was written with is loaded again, the others are not.
     */
    signatures?: {
        readonly [M in ModelName]?: string;
    };
    models: readonly ModelName[];
    /** Models loaded only by queries, not by the bootstrap. */
    lazy?: readonly ModelName[];
    /** Every row of `models` the user may read, and the sync id they are as of. */
    bootstrap(models: readonly ModelName[]): Promise<{
        lastSyncId: number;
        rows: Record<string, Row[]>;
    }>;
    /**
     * The rows of `model` that `source` returns for `params` (column = value),
     * and a sync id they are at least as new as (read before the rows).
     */
    query?(model: ModelName, source: string, params: Record<string, unknown>): Promise<{
        syncId: number;
        rows: Row[];
    }>;
    /**
     * Sync actions after `syncId`, oldest first, at most `limit`. A page
     * shorter than `limit` means there are no more. The server may compact
     * them (only the newest action of each row), as long as the last action
     * of a page is the newest one up to its id. `{ reset: true }` says the
     * client is too far behind: the engine bootstraps again instead.
     */
    delta(syncId: number, limit: number): Promise<SyncAction[] | DeltaPage | DeltaReset>;
    /** Calls `poke` when there may be new sync actions; returns the unsubscribe. */
    subscribe(poke: () => void): () => void;
    /**
     * Sends transactions to the server, which runs them in order. Throws when
     * the server could not be reached (they are sent again later).
     */
    send(batch: {
        name: string;
        args: unknown[];
    }[]): Promise<{
        error?: string;
        syncId: number;
    }[]>;
    /** A transaction failed that no caller waits for (e.g. sent after a reload). */
    onError(name: string, error: string): void;
};
/** `EngineConfig.delta`'s answer when catching up would cost more than a bootstrap. */
export type DeltaReset = {
    reset: true;
};
/**
 * A page that leaves out actions: `syncId` is how far it got (its last
 * action may be older), `changed` the models it left actions out of.
 */
export type DeltaPage = {
    actions: SyncAction[];
    syncId: number;
    changed?: readonly string[];
};
/**
 * How the engine is doing, for the app to show. "offline" and "failed" also
 * stand before the first load is done (`isReady` false); the engine keeps
 * trying by itself in either.
 */
export type SyncStatus = "loading" | "ready" | "offline" | "failed";
/** Transactions per request; the rest go in the next one. */
export declare const BATCH_LIMIT = 100;
export declare class SyncEngine {
    private config;
    readonly pool: Pool;
    /** Resolves once the pool holds data (from IndexedDB or a bootstrap). */
    readonly ready: Promise<void>;
    isReady: boolean;
    private db;
    private lastSyncId;
    private asOf;
    private lazy;
    /** Failed requests in a row, and what they say. */
    private failures;
    private problem;
    private tab;
    private transactions;
    private waiting;
    private sending;
    private stopped;
    private retries;
    private retryTimer;
    private pokeTimer;
    private catchingUp;
    private catchUpAgain;
    private cleanup;
    private queries;
    /** One draft per row, as Linear has one model object per row. */
    private drafts;
    /** Saved edits of this tab, newest last, for `undo`; undone ones for `redo`. */
    private done;
    private undone;
    private replaying;
    private refetchTimer;
    private refetch;
    constructor(config: EngineConfig);
    /**
     * Makes an edit: applies `changes` to the pool now and sends the server
     * mutation `name(...args)` behind it. Resolves to the error message once
     * it failed (and was rolled back), or undefined once the server ran it.
     */
    commit<N extends MutationName>(name: N, args: MutationArgs<N>, changes: Change[]): Promise<string | undefined>;
    /**
     * A draft of a row in the pool: assign fields, then `save()` (see
     * `draft.ts`). Throws when the pool has no such row.
     */
    draft<M extends ModelName>(model: M, id: string): Draft<RowOf<M>>;
    /** Called by a draft's `save()`: the edit, for `undo`, unless it fails. */
    remember(edit: Edit, result: Promise<string | undefined>): void;
    /** An edit that was rolled back has nothing to take back or make again. */
    private forgetIfFailed;
    /** Whether `undo` / `redo` has an edit to take back or make again. */
    get canUndo(): boolean;
    get canRedo(): boolean;
    /**
     * Takes back this tab's last saved edit, as a new transaction: the old
     * values are saved again (a created row is deleted). Deletes can't be
     * undone. Resolves like `save()`; undefined when there is nothing to undo.
     */
    undo(): Promise<string | undefined>;
    /** Makes the last undone edit again. */
    redo(): Promise<string | undefined>;
    /** Saves `fields` on a row (null deletes it) without remembering it. */
    private replay;
    /**
     * A new row as a draft: not in the pool until `save()` inserts it. The id
     * is `fields.id` or a new UUID.
     */
    create<M extends ModelName>(model: M, fields?: Partial<FieldsOf<M>> & {
        id?: string;
    }): Draft<RowOf<M>>;
    /**
     * The rows of a query (see `QuerySpec`), from the pool; the same array
     * until they change. Undefined until it was fetched once (here or in an
     * earlier visit): call `loadQuery` or `watchQuery` to fetch it.
     */
    queryRows<M extends ModelName>(spec: QuerySpec<M>): RowOf<M>[] | undefined;
    /**
     * Fetches a query and adds its rows to the pool. One fetch per query at a
     * time: a call while one runs gets that one. Rejects when it fails and
     * the query has no rows from before.
     */
    loadQuery<M extends ModelName>(spec: QuerySpec<M>): Promise<void>;
    /**
     * Keeps a query fresh while it is shown: fetches it now and, for a query
     * without `filter`, again whenever its model changes. Returns the stop.
     */
    watchQuery<M extends ModelName>(spec: QuerySpec<M>): () => undefined;
    /** Fetches what changed on the server now (e.g. after a server action). */
    sync(): Promise<void>;
    /** Whether edits are waiting to be sent or confirmed. */
    get pending(): boolean;
    /** See `SyncStatus`; pool subscribers hear of changes. */
    get status(): SyncStatus;
    /** The IndexedDB name. */
    get name(): string;
    stop(): void;
    private start;
    /**
     * The cache as far as it can be used: the rows of the models in `fresh`.
     * Null without one (first visit, other `schemaVersion`).
     */
    private readCache;
    private restoreQueries;
    private signatures;
    /**
     * Takes over stored transactions whose tab is gone (reloaded or closed).
     * Those of tabs still open stay theirs.
     */
    private adopt;
    /** Held as long as this tab lives, so other tabs know it is open. */
    private holdTabLock;
    /**
     * Loads the models the cache has no usable rows of (all without one) and
     * writes them to it.
     */
    private bootstrap;
    /**
     * Bootstraps again while running, when the server says this client is
     * too far behind (`DeltaReset`), like Replicache's `clear` patch: the
     * pool gets the server's rows, the edits not confirmed yet stay laid over
     * them, and nothing reloads. Lazy models are emptied and the shown
     * queries fetched again, since the actions that kept them current were
     * skipped. A failure is thrown to `catchUp`; the next poke tries again.
     */
    private reset;
    private subscribe;
    /**
     * Catches up in a moment. Pokes in between change nothing: waiting for a
     * quiet moment would put it off as long as someone keeps writing.
     */
    private poke;
    private worked;
    /** A request failed (null: the browser says it is offline). */
    private failed;
    /** Applies every sync action after `lastSyncId`; one run at a time. */
    private catchUp;
    private applyPage;
    /**
     * Whether an action's row belongs in the pool: any row of an ordinary
     * model; of a lazy one those already loaded, and new ones that a shown
     * query asks for.
     */
    private keeps;
    /** Drops the transactions whose effect has arrived as a sync action. */
    private completeConfirmed;
    /** Sends the transactions not sent yet, in order, as batches. */
    private flush;
    private queryState;
    private fetchQuery;
    /**
     * The rows a query had before and its new answer lacks: deleted on the
     * server, unless another shown query still has them.
     */
    private goneFrom;
    /**
     * Fetches again the shown queries whose answer may have changed: those
     * without `filter` (the client can't tell), and all of a model the delta
     * left actions out of (`left`). At most once per REFETCH_MS.
     */
    private refetchQueries;
    /** Writes `models` to the cache as the pool has them now. */
    private persist;
    private store;
    private unstore;
}
/** A query's identity: model, source and params (in key order). */
export declare function queryKey(spec: QuerySpec<ModelName>): string;
