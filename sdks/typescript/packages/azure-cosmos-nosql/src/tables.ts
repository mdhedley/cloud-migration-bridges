import {
  type AuditActor,
  type AuditActorInput,
  BridgeClient,
  type BridgeClientOptions,
  schemaModeFromEnv,
} from "@cloud-migration-bridges/core";
import { Firestore } from "@google-cloud/firestore";
import { type FirestoreLike, runFirestoreTransaction } from "./client.js";
import { formatAzureTableEtag, tableDocId } from "./codec.js";
import { TableBridgeError } from "./errors.js";

export interface TableEntity {
  readonly partitionKey: string;
  readonly rowKey: string;
  readonly [key: string]: unknown;
}

export interface TableClientOptions extends BridgeClientOptions {
  readonly projectId?: string;
  readonly databaseId?: string;
  readonly firestore?: Firestore;
}

export class GcpTableClient extends BridgeClient<Firestore> {
  readonly tableName: string;
  private readonly opts: TableClientOptions;

  constructor(tableName: string, options: TableClientOptions = {}) {
    const fs =
      options.firestore ??
      new Firestore({
        projectId: options.projectId ?? process.env["GCP_PROJECT_ID"] ?? "cloud-migration-bridges",
        databaseId: options.databaseId ?? "(default)",
      });
    super(fs, {
      schemaMode: options.schemaMode ?? schemaModeFromEnv(),
      boundAuditActor: options.boundAuditActor,
    });
    this.tableName = tableName;
    this.opts = options;
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new GcpTableClient(this.tableName, {
      ...this.opts,
      firestore: this.native,
      schemaMode: this.schemaMode,
      boundAuditActor: actor,
    }) as this;
  }

  private get fs(): FirestoreLike {
    return this.native as unknown as FirestoreLike;
  }

  async createEntity(entity: TableEntity): Promise<Record<string, unknown>> {
    const did = tableDocId(entity.partitionKey, entity.rowKey);
    const snap = await this.fs.collection(this.tableName).doc(did).get();
    if (snap.exists) {
      throw new TableBridgeError(409, "EntityAlreadyExists", "The specified entity already exists");
    }
    const stored: Record<string, unknown> = {
      ...structuredClone(entity),
      PartitionKey: entity.partitionKey,
      RowKey: entity.rowKey,
      Timestamp: new Date().toISOString(),
    };
    await this.fs.collection(this.tableName).doc(did).set(stored);
    stored["odata.etag"] = formatAzureTableEtag(BigInt(Date.now()) * 1_000_000n);
    return stored;
  }

  async getEntity(partitionKey: string, rowKey: string): Promise<Record<string, unknown>> {
    const did = tableDocId(partitionKey, rowKey);
    const snap = await this.fs.collection(this.tableName).doc(did).get();
    if (!snap.exists) {
      throw new TableBridgeError(404, "ResourceNotFound", "Entity not found");
    }
    const data = structuredClone(snap.data() ?? {});
    data["odata.etag"] = formatAzureTableEtag(BigInt(Date.now()) * 1_000_000n);
    return data;
  }

  async submitTransaction(
    actions: readonly (["create" | "update", TableEntity])[],
  ): Promise<Record<string, unknown>[]> {
    if (actions.length === 0 || actions.length > 100) {
      throw new TableBridgeError(400, "InvalidInput", "Transaction must contain 1..100 actions");
    }
    const pks = new Set(actions.map(([, ent]) => ent.partitionKey));
    if (pks.size > 1) {
      throw new TableBridgeError(400, "InvalidInput", "Cross-PartitionKey $batch is rejected");
    }
    return runFirestoreTransaction(this.native, async (tx) => {
      const col = this.fs.collection(this.tableName);
      const working = new Map<string, Record<string, unknown> | undefined>();
      const staged: Array<{ did: string; fields: Record<string, unknown> }> = [];
      const out: Record<string, unknown>[] = [];

      for (const [action, ent] of actions) {
        const did = tableDocId(ent.partitionKey, ent.rowKey);
        let cur: Record<string, unknown> | undefined;
        if (working.has(did)) {
          cur = working.get(did);
        } else {
          const snap = await tx.get(col.doc(did));
          cur = snap.exists ? snap.data() : undefined;
        }
        if (action === "create") {
          if (cur !== undefined) {
            throw new TableBridgeError(409, "EntityAlreadyExists", "The specified entity already exists");
          }
          const stored: Record<string, unknown> = {
            ...structuredClone(ent),
            PartitionKey: ent.partitionKey,
            RowKey: ent.rowKey,
            Timestamp: new Date().toISOString(),
          };
          working.set(did, stored);
          staged.push({ did, fields: stored });
          out.push({
            ...structuredClone(stored),
            "odata.etag": formatAzureTableEtag(BigInt(Date.now()) * 1_000_000n),
          });
        } else {
          if (cur === undefined) {
            throw new TableBridgeError(404, "ResourceNotFound", "Entity not found");
          }
          const next: Record<string, unknown> = {
            ...structuredClone(cur),
            ...structuredClone(ent),
            PartitionKey: ent.partitionKey,
            RowKey: ent.rowKey,
            Timestamp: new Date().toISOString(),
          };
          working.set(did, next);
          staged.push({ did, fields: next });
          out.push({
            ...structuredClone(next),
            "odata.etag": formatAzureTableEtag(BigInt(Date.now()) * 1_000_000n),
          });
        }
      }
      for (const s of staged) {
        tx.set(col.doc(s.did), s.fields);
      }
      return out;
    });
  }
}

export type TableActorInput = AuditActorInput;
export { GcpTableClient as TableClient };
