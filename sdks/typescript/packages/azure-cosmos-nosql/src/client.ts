import { AsyncLocalStorage } from "node:async_hooks";
import {
  type AuditActor,
  type AuditActorInput,
  BridgeClient,
  type BridgeClientOptions,
  METADATA_REQUEST_REASON,
  SchemaMode,
  compileQuery,
  evalChunkedResidualScan,
  getMaxResidualScanDocs,
  schemaModeFromEnv,
} from "@cloud-migration-bridges/core";
import { Firestore } from "@google-cloud/firestore";
import {
  OVERFLOW_COLLECTION,
  type PatchOperation,
  applyCosmosPatch,
  cosmosDocId,
  documentFieldsToCosmosItemAsync,
  encodeCosmosDocumentWithOverflow,
  encodeDocKeyComponent,
  formatCosmosEtag,
  isDocExpired,
  parseCosmosEtag,
  stripSystemFields,
  validateCosmosParameters,
} from "./codec.js";
import {
  type BatchResultEntry,
  CosmosBadRequestError,
  CosmosBatchError,
  CosmosBridgeError,
  CosmosConflictError,
  CosmosPreconditionFailedError,
  CosmosResourceNotFoundError,
  mapKernelErrorToCosmos,
} from "./errors.js";

const requestReasonStorage = new AsyncLocalStorage<string>();

export function currentRequestReason(): string | undefined {
  return requestReasonStorage.getStore();
}

interface FirestoreCallOptions {
  otherArgs?: { headers?: Record<string, string> };
  [key: string]: unknown;
}

class AuditedFirestore extends Firestore {
  createCallOptions(methodName: string, retryCodes?: number[]): FirestoreCallOptions {
    const base = (
      Firestore.prototype as unknown as {
        createCallOptions(m: string, r?: number[]): FirestoreCallOptions;
      }
    ).createCallOptions.call(this, methodName, retryCodes);
    const reason = requestReasonStorage.getStore();
    if (reason) {
      base.otherArgs = base.otherArgs ?? {};
      base.otherArgs.headers = {
        ...base.otherArgs.headers,
        [METADATA_REQUEST_REASON]: reason,
      };
    }
    return base;
  }
}

export interface FirestoreDocSnapLike {
  readonly exists: boolean;
  readonly id: string;
  readonly updateTime?: { seconds: number; nanoseconds: number } | Date;
  data(): Record<string, unknown> | undefined;
}

export interface FirestoreDocRefLike {
  get(): Promise<FirestoreDocSnapLike>;
  set(data: Record<string, unknown>): Promise<unknown>;
  delete(): Promise<unknown>;
}

export interface FirestoreTxLike {
  get(ref: FirestoreDocRefLike): Promise<FirestoreDocSnapLike>;
  set(ref: FirestoreDocRefLike, data: Record<string, unknown>): void;
  delete(ref: FirestoreDocRefLike): void;
}

export interface FirestoreLike {
  collection(name: string): {
    doc(id: string): FirestoreDocRefLike;
    get?(): Promise<{ docs: FirestoreDocSnapLike[] }>;
  };
  runTransaction?<R>(updateFn: (tx: FirestoreTxLike) => Promise<R>): Promise<R>;
}

export async function runFirestoreTransaction<T>(
  native: unknown,
  fn: (tx: FirestoreTxLike) => Promise<T>,
): Promise<T> {
  const maybeTx = native as {
    runTransaction?: <R>(updateFn: (t: unknown) => Promise<R>) => Promise<R>;
  };
  if (typeof maybeTx.runTransaction === "function") {
    return maybeTx.runTransaction((t) => fn(t as FirestoreTxLike));
  }
  const pending: Array<() => Promise<unknown>> = [];
  const res = await fn({
    get: (ref) => ref.get(),
    set: (ref, data) => {
      pending.push(() => ref.set(data));
    },
    delete: (ref) => {
      pending.push(() => ref.delete());
    },
  });
  for (const op of pending) {
    await op();
  }
  return res;
}

export interface CosmosBridgeOptions extends BridgeClientOptions {
  readonly projectId?: string;
  readonly databaseId?: string;
  readonly backendProfile?: "FIRESTORE_ENTERPRISE" | "SPANNER" | "BIGTABLE";
  readonly firestore?: Firestore;
  readonly overflowMode?: "AUTO_CHUNK" | "REJECT_413";
  readonly strictLimit?: boolean;
}

export interface CosmosQuerySpec {
  readonly query: string;
  readonly parameters?: readonly { name: string; value: unknown }[];
}

export interface CosmosBatchOperation {
  readonly operationType: "Create" | "Upsert" | "Replace" | "Patch" | "Delete";
  readonly id?: string;
  readonly ifMatch?: string;
  readonly resourceBody?: Record<string, unknown>;
}

function snapTimestampNs(snap: FirestoreDocSnapLike): bigint {
  if (!snap.updateTime) {
    return BigInt(Date.now()) * 1_000_000n;
  }
  if (snap.updateTime instanceof Date) {
    return BigInt(snap.updateTime.getTime()) * 1_000_000n;
  }
  return BigInt(snap.updateTime.seconds) * 1_000_000_000n + BigInt(snap.updateTime.nanoseconds);
}

export class GcpCosmosClient extends BridgeClient<Firestore> {
  private readonly opts: CosmosBridgeOptions;

  constructor(options: CosmosBridgeOptions = {}) {
    const fs =
      options.firestore ??
      new AuditedFirestore({
        projectId: options.projectId ?? process.env["GCP_PROJECT_ID"] ?? "cloud-migration-bridges",
        databaseId: options.databaseId ?? "(default)",
        useBigInt: true,
      });
    super(fs, {
      schemaMode: options.schemaMode ?? schemaModeFromEnv(),
      boundAuditActor: options.boundAuditActor,
    });
    this.opts = options;
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new GcpCosmosClient({
      ...this.opts,
      firestore: this.native,
      schemaMode: this.schemaMode,
      boundAuditActor: actor,
    }) as this;
  }

  database(id: string): GcpDatabase {
    return new GcpDatabase(this, id, this.opts);
  }

  /** @internal */
  runAudited<T>(op: string, container: string, fn: () => Promise<T>): Promise<T> {
    const headers = this.buildAuditHeaders({ srcOp: `cosmos.${op}`, collection: container });
    return requestReasonStorage.run(headers.requestReason, fn);
  }

  /** @internal */
  getOverflowMode(): "AUTO_CHUNK" | "REJECT_413" {
    return this.opts.overflowMode ?? "AUTO_CHUNK";
  }

  /** @internal */
  getStrictLimit(): boolean {
    return this.opts.strictLimit ?? true;
  }
}

export class GcpDatabase {
  readonly id: string;
  private readonly client: GcpCosmosClient;
  private readonly opts: CosmosBridgeOptions;

  constructor(client: GcpCosmosClient, id: string, opts: CosmosBridgeOptions) {
    this.client = client;
    this.id = id;
    this.opts = opts;
  }

  get native(): Firestore {
    return this.client.native;
  }

  container(id: string): GcpContainer {
    return new GcpContainer(this.client, this.id, id, this.opts);
  }
}

export class GcpContainer {
  readonly id: string;
  readonly databaseId: string;
  private readonly client: GcpCosmosClient;
  private readonly opts: CosmosBridgeOptions;

  constructor(client: GcpCosmosClient, databaseId: string, id: string, opts: CosmosBridgeOptions) {
    this.client = client;
    this.databaseId = databaseId;
    this.id = id;
    this.opts = opts;
  }

  get native(): Firestore {
    return this.client.native;
  }

  get schemaMode(): SchemaMode {
    return this.client.schemaMode;
  }

  withAuditActor<T>(actor: AuditActorInput, fn: () => T): T {
    return this.client.withAuditActor(actor, fn);
  }

  forAuditActor(actor: AuditActorInput): GcpContainer {
    return new GcpContainer(this.client.forAuditActor(actor), this.databaseId, this.id, this.opts);
  }

  private get fs(): FirestoreLike {
    return this.client.native as unknown as FirestoreLike;
  }

  private async readRaw(
    docId: string,
    tx?: FirestoreTxLike,
  ): Promise<{ fields: Record<string, unknown>; tsNs: bigint } | undefined> {
    const ref = this.fs.collection(this.id).doc(docId);
    const snap = tx ? await tx.get(ref) : await ref.get();
    if (!snap.exists) return undefined;
    const data = snap.data();
    if (!data || isDocExpired(data)) return undefined;
    return { fields: data, tsNs: snapTimestampNs(snap) };
  }

  private async fetchOverflowChunk(
    chunkId: string,
    tx?: FirestoreTxLike,
  ): Promise<Record<string, unknown> | undefined> {
    const ref = this.fs.collection(OVERFLOW_COLLECTION).doc(chunkId);
    const snap = tx ? await tx.get(ref) : await ref.get();
    if (!snap.exists) return undefined;
    return snap.data();
  }

  private async saveWithOverflow(
    docId: string,
    fields: Record<string, unknown>,
    overflowDocs: Array<{ id: string; fields: Record<string, unknown> }>,
  ): Promise<void> {
    if (overflowDocs.length === 0) {
      await this.fs.collection(this.id).doc(docId).set(fields);
      return;
    }
    await runFirestoreTransaction(this.client.native, async (tx) => {
      tx.set(this.fs.collection(this.id).doc(docId), fields);
      for (const chunk of overflowDocs) {
        tx.set(this.fs.collection(OVERFLOW_COLLECTION).doc(chunk.id), chunk.fields);
      }
    });
  }

  readonly items = {
    create: async <T extends Record<string, unknown>>(
      body: T,
      partitionKey?: unknown,
    ): Promise<{ resource: T & Record<string, unknown>; statusCode: number }> => {
      const pk = partitionKey ?? body["pk"];
      const itemId = body["id"];
      if (typeof itemId !== "string" || itemId.trim() === "") {
        throw new CosmosBadRequestError("Document must contain a non-empty string 'id'");
      }
      const docId = cosmosDocId(pk, itemId);
      return this.client.runAudited("CreateItem", this.id, async () => {
        const existing = await this.readRaw(docId);
        if (existing) {
          throw new CosmosConflictError(`Entity ${itemId} already exists`);
        }
        const { fields, overflowDocs } = encodeCosmosDocumentWithOverflow(body, pk, this.id, docId, this.schemaMode, {
          overflowMode: this.client.getOverflowMode(),
          strictLimit: this.client.getStrictLimit(),
        });
        await this.saveWithOverflow(docId, fields, overflowDocs);
        const saved = await this.readRaw(docId);
        const res = await documentFieldsToCosmosItemAsync(saved?.fields ?? fields, {
          databaseId: this.databaseId,
          containerId: this.id,
          docId,
          updateTimeNs: saved?.tsNs ?? BigInt(Date.now()) * 1_000_000n,
          fetchChunk: (cid) => this.fetchOverflowChunk(cid),
        });
        return { resource: res as T & Record<string, unknown>, statusCode: 201 };
      });
    },

    upsert: async <T extends Record<string, unknown>>(
      body: T,
      partitionKey?: unknown,
    ): Promise<{ resource: T & Record<string, unknown>; statusCode: number }> => {
      const pk = partitionKey ?? body["pk"];
      const itemId = body["id"];
      if (typeof itemId !== "string" || itemId.trim() === "") {
        throw new CosmosBadRequestError("Document must contain a non-empty string 'id'");
      }
      const docId = cosmosDocId(pk, itemId);
      return this.client.runAudited("UpsertItem", this.id, async () => {
        const existed = (await this.readRaw(docId)) !== undefined;
        const { fields, overflowDocs } = encodeCosmosDocumentWithOverflow(body, pk, this.id, docId, this.schemaMode, {
          overflowMode: this.client.getOverflowMode(),
          strictLimit: this.client.getStrictLimit(),
        });
        await this.saveWithOverflow(docId, fields, overflowDocs);
        const saved = await this.readRaw(docId);
        const res = await documentFieldsToCosmosItemAsync(saved?.fields ?? fields, {
          databaseId: this.databaseId,
          containerId: this.id,
          docId,
          updateTimeNs: saved?.tsNs ?? BigInt(Date.now()) * 1_000_000n,
          fetchChunk: (cid) => this.fetchOverflowChunk(cid),
        });
        return { resource: res as T & Record<string, unknown>, statusCode: existed ? 200 : 201 };
      });
    },

    batch: async (
      operations: readonly CosmosBatchOperation[],
      partitionKey: unknown,
    ): Promise<{ result: readonly BatchResultEntry[] }> => {
      if (operations.length === 0 || operations.length > 100) {
        throw new CosmosBadRequestError("TransactionalBatch must contain 1..100 operations");
      }
      return this.client.runAudited("TransactionalBatch", this.id, async () => {
        return runFirestoreTransaction(this.client.native, async (tx) => {
          const results: BatchResultEntry[] = [];
          const staged: { kind: "set" | "delete"; collection: string; docId: string; fields?: Record<string, unknown> }[] = [];
          const working = new Map<string, { fields: Record<string, unknown>; tsNs: bigint } | undefined>();

          const getWorking = async (did: string) => {
            if (working.has(did)) return working.get(did);
            return this.readRaw(did, tx);
          };

          for (let idx = 0; idx < operations.length; idx++) {
            const op = operations[idx]!;
            const itemId = String(op.id ?? op.resourceBody?.["id"] ?? "");
            const did = cosmosDocId(partitionKey, itemId);
            try {
              const existing = await getWorking(did);
              if (op.operationType === "Create") {
                if (existing) throw new CosmosConflictError("Duplicate id");
                const { fields, overflowDocs } = encodeCosmosDocumentWithOverflow(
                  op.resourceBody ?? {},
                  partitionKey,
                  this.id,
                  did,
                  this.schemaMode,
                  {
                    overflowMode: this.client.getOverflowMode(),
                    strictLimit: this.client.getStrictLimit(),
                  },
                );
                const tsNs = BigInt(Date.now()) * 1_000_000n;
                working.set(did, { fields, tsNs });
                staged.push({ kind: "set", collection: this.id, docId: did, fields });
                for (const c of overflowDocs) {
                  staged.push({ kind: "set", collection: OVERFLOW_COLLECTION, docId: c.id, fields: c.fields });
                }
                results.push({ statusCode: 201, eTag: formatCosmosEtag(tsNs) });
              } else if (op.operationType === "Upsert") {
                const { fields, overflowDocs } = encodeCosmosDocumentWithOverflow(
                  op.resourceBody ?? {},
                  partitionKey,
                  this.id,
                  did,
                  this.schemaMode,
                  {
                    overflowMode: this.client.getOverflowMode(),
                    strictLimit: this.client.getStrictLimit(),
                  },
                );
                const tsNs = BigInt(Date.now()) * 1_000_000n;
                working.set(did, { fields, tsNs });
                staged.push({ kind: "set", collection: this.id, docId: did, fields });
                for (const c of overflowDocs) {
                  staged.push({ kind: "set", collection: OVERFLOW_COLLECTION, docId: c.id, fields: c.fields });
                }
                results.push({ statusCode: existing ? 200 : 201, eTag: formatCosmosEtag(tsNs) });
              } else if (op.operationType === "Replace") {
                if (!existing) throw new CosmosResourceNotFoundError("Missing item");
                if (op.ifMatch && op.ifMatch !== "*" && parseCosmosEtag(op.ifMatch) !== existing.tsNs) {
                  throw new CosmosPreconditionFailedError("ETag mismatch");
                }
                const { fields, overflowDocs } = encodeCosmosDocumentWithOverflow(
                  op.resourceBody ?? {},
                  partitionKey,
                  this.id,
                  did,
                  this.schemaMode,
                  {
                    overflowMode: this.client.getOverflowMode(),
                    strictLimit: this.client.getStrictLimit(),
                  },
                );
                const tsNs = BigInt(Date.now()) * 1_000_000n;
                working.set(did, { fields, tsNs });
                staged.push({ kind: "set", collection: this.id, docId: did, fields });
                for (const c of overflowDocs) {
                  staged.push({ kind: "set", collection: OVERFLOW_COLLECTION, docId: c.id, fields: c.fields });
                }
                results.push({ statusCode: 200, eTag: formatCosmosEtag(tsNs) });
              } else if (op.operationType === "Patch") {
                if (!existing) throw new CosmosResourceNotFoundError("Missing item");
                if (op.ifMatch && op.ifMatch !== "*" && parseCosmosEtag(op.ifMatch) !== existing.tsNs) {
                  throw new CosmosPreconditionFailedError("ETag mismatch");
                }
                const decoded = await documentFieldsToCosmosItemAsync(existing.fields, {
                  databaseId: this.databaseId,
                  containerId: this.id,
                  docId: did,
                  updateTimeNs: existing.tsNs,
                  fetchChunk: (cid) => this.fetchOverflowChunk(cid, tx),
                });
                const body = op.resourceBody ?? {};
                const patched = applyCosmosPatch(
                  stripSystemFields(decoded),
                  (body["operations"] as PatchOperation[] | undefined) ?? [],
                  body["condition"] as string | undefined,
                );
                const { fields, overflowDocs } = encodeCosmosDocumentWithOverflow(
                  patched,
                  partitionKey,
                  this.id,
                  did,
                  this.schemaMode,
                  {
                    overflowMode: this.client.getOverflowMode(),
                    strictLimit: this.client.getStrictLimit(),
                  },
                );
                const tsNs = BigInt(Date.now()) * 1_000_000n;
                working.set(did, { fields, tsNs });
                staged.push({ kind: "set", collection: this.id, docId: did, fields });
                for (const c of overflowDocs) {
                  staged.push({ kind: "set", collection: OVERFLOW_COLLECTION, docId: c.id, fields: c.fields });
                }
                results.push({ statusCode: 200, eTag: formatCosmosEtag(tsNs) });
              } else if (op.operationType === "Delete") {
                if (!existing) throw new CosmosResourceNotFoundError("Missing item");
                working.set(did, undefined);
                staged.push({ kind: "delete", collection: this.id, docId: did });
                results.push({ statusCode: 204 });
              } else {
                throw new CosmosBadRequestError(`Unsupported batch op: ${String(op.operationType)}`);
              }
            } catch (err) {
              if (err instanceof CosmosBridgeError) {
                const rb: BatchResultEntry[] = operations.map((_, j) => ({
                  statusCode: j === idx ? err.statusCode : 424,
                }));
                throw new CosmosBatchError(err.message, rb, err.statusCode);
              }
              throw err;
            }
          }

          for (const s of staged) {
            const ref = this.fs.collection(s.collection).doc(s.docId);
            if (s.kind === "delete") {
              tx.delete(ref);
            } else {
              tx.set(ref, s.fields!);
            }
          }
          return { result: results };
        });
      });
    },

    query: <T = unknown>(spec: CosmosQuerySpec, partitionKey?: unknown) => ({
      fetchAll: async (): Promise<{ resources: T[] }> => {
        return this.client.runAudited("QueryItems", this.id, async () => {
          const params = validateCosmosParameters(spec.parameters);
          const maxScanDocs = getMaxResidualScanDocs();
          const hasPartitionKey = partitionKey !== undefined;
          const pkString =
            partitionKey === undefined
              ? undefined
              : partitionKey === null
                ? "__undefined__"
                : String(partitionKey);

          let compiled;
          try {
            compiled = compileQuery({
              dialect: "cosmos-sql",
              query: spec.query,
              ...(params !== undefined ? { params } : {}),
              containerId: this.id,
              ...(pkString !== undefined ? { partitionKey: pkString } : {}),
              hasPartitionKey,
              schemaMode: this.schemaMode,
              maxScanDocs,
            });
          } catch (err) {
            throw mapKernelErrorToCosmos(err);
          }

          const plan = compiled.pushdownPlan;
          const pkPrefix =
            plan.query.keyRange.prefixId !== ""
              ? plan.query.keyRange.prefixId
              : pkString !== undefined
                ? `${encodeDocKeyComponent(pkString)}#~#`
                : undefined;

          const col = this.fs.collection(this.id) as {
            get?(): Promise<{ docs: FirestoreDocSnapLike[] }>;
            where?(field: string, op: string, val: unknown): unknown;
          };

          const snapList = col.get ? (await col.get()).docs : [];
          const docs: Record<string, unknown>[] = [];
          for (const snap of snapList) {
            if (!snap.exists) continue;
            const d = snap.data();
            if (!d || isDocExpired(d)) continue;
            const snapId = snap.id ?? "";
            if (pkPrefix !== undefined && snapId.includes("#~#")) {
              if (!snapId.startsWith(pkPrefix)) continue;
            }
            const item = await documentFieldsToCosmosItemAsync(d, {
              databaseId: this.databaseId,
              containerId: this.id,
              docId: snapId,
              updateTimeNs: snapTimestampNs(snap),
              fetchChunk: (cid) => this.fetchOverflowChunk(cid),
            });
            if (pkPrefix !== undefined && !snapId.includes("#~#") && item["pk"] !== partitionKey) {
              continue;
            }
            docs.push(item);
          }

          try {
            const scanRes = evalChunkedResidualScan<T>({
              dialect: "cosmos-sql",
              query: spec.query,
              compileResult: compiled,
              ...(params !== undefined ? { params } : {}),
              docs,
              schemaMode: this.schemaMode,
              maxScanDocs,
            });
            return { resources: scanRes.items };
          } catch (err) {
            throw mapKernelErrorToCosmos(err);
          }
        });
      },
    }),
  };

  item(id: string, partitionKey: unknown) {
    const docId = cosmosDocId(partitionKey, id);
    return {
      read: async <T = Record<string, unknown>>(): Promise<{ resource: T }> => {
        return this.client.runAudited("ReadItem", this.id, async () => {
          const found = await this.readRaw(docId);
          if (!found) throw new CosmosResourceNotFoundError(`Item ${id} not found`);
          const res = await documentFieldsToCosmosItemAsync(found.fields, {
            databaseId: this.databaseId,
            containerId: this.id,
            docId,
            updateTimeNs: found.tsNs,
            fetchChunk: (cid) => this.fetchOverflowChunk(cid),
          });
          return { resource: res as T };
        });
      },
      replace: async <T extends Record<string, unknown>>(
        body: T,
        opts?: { etag?: string },
      ): Promise<{ resource: T & Record<string, unknown> }> => {
        return this.client.runAudited("ReplaceItem", this.id, async () => {
          const existing = await this.readRaw(docId);
          if (!existing) throw new CosmosResourceNotFoundError(`Item ${id} not found`);
          if (opts?.etag && opts.etag !== "*" && parseCosmosEtag(opts.etag) !== existing.tsNs) {
            throw new CosmosPreconditionFailedError("ETag mismatch");
          }
          const { fields, overflowDocs } = encodeCosmosDocumentWithOverflow(
            body,
            partitionKey,
            this.id,
            docId,
            this.schemaMode,
            {
              overflowMode: this.client.getOverflowMode(),
              strictLimit: this.client.getStrictLimit(),
            },
          );
          await this.saveWithOverflow(docId, fields, overflowDocs);
          const saved = await this.readRaw(docId);
          const res = await documentFieldsToCosmosItemAsync(saved?.fields ?? fields, {
            databaseId: this.databaseId,
            containerId: this.id,
            docId,
            updateTimeNs: saved?.tsNs ?? BigInt(Date.now()) * 1_000_000n,
            fetchChunk: (cid) => this.fetchOverflowChunk(cid),
          });
          return { resource: res as T & Record<string, unknown> };
        });
      },
      patch: async <T = Record<string, unknown>>(
        operations: readonly PatchOperation[],
        opts?: { condition?: string; etag?: string },
      ): Promise<{ resource: T }> => {
        return this.client.runAudited("PatchItem", this.id, async () => {
          const existing = await this.readRaw(docId);
          if (!existing) throw new CosmosResourceNotFoundError(`Item ${id} not found`);
          if (opts?.etag && opts.etag !== "*" && parseCosmosEtag(opts.etag) !== existing.tsNs) {
            throw new CosmosPreconditionFailedError("ETag mismatch");
          }
          const decoded = await documentFieldsToCosmosItemAsync(existing.fields, {
            databaseId: this.databaseId,
            containerId: this.id,
            docId,
            updateTimeNs: existing.tsNs,
            fetchChunk: (cid) => this.fetchOverflowChunk(cid),
          });
          const patched = applyCosmosPatch(stripSystemFields(decoded), operations, opts?.condition);
          const { fields, overflowDocs } = encodeCosmosDocumentWithOverflow(
            patched,
            partitionKey,
            this.id,
            docId,
            this.schemaMode,
            {
              overflowMode: this.client.getOverflowMode(),
              strictLimit: this.client.getStrictLimit(),
            },
          );
          await this.saveWithOverflow(docId, fields, overflowDocs);
          const saved = await this.readRaw(docId);
          const res = await documentFieldsToCosmosItemAsync(saved?.fields ?? fields, {
            databaseId: this.databaseId,
            containerId: this.id,
            docId,
            updateTimeNs: saved?.tsNs ?? BigInt(Date.now()) * 1_000_000n,
            fetchChunk: (cid) => this.fetchOverflowChunk(cid),
          });
          return { resource: res as T };
        });
      },
      delete: async (opts?: { etag?: string }): Promise<void> => {
        return this.client.runAudited("DeleteItem", this.id, async () => {
          const existing = await this.readRaw(docId);
          if (!existing) throw new CosmosResourceNotFoundError(`Item ${id} not found`);
          if (opts?.etag && opts.etag !== "*" && parseCosmosEtag(opts.etag) !== existing.tsNs) {
            throw new CosmosPreconditionFailedError("ETag mismatch");
          }
          await this.fs.collection(this.id).doc(docId).delete();
        });
      },
    };
  }
}

export { CosmosClientAlias as CosmosClient };
const CosmosClientAlias = GcpCosmosClient;
