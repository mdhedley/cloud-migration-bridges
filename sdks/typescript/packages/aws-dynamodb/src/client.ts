import { AsyncLocalStorage } from "node:async_hooks";
import {
  type AuditActor,
  BridgeClient,
  type BridgeClientOptions,
  METADATA_REQUEST_REASON,
  schemaModeFromEnv,
} from "@cloud-migration-bridges/core";
import { Firestore } from "@google-cloud/firestore";
import {
  type AttributeValueMap,
  bytesFromValue,
  documentFieldsToItem,
  encodeDocKeyComponent,
  encodeElen,
  encodeOrderedStringKey,
  itemToDocumentFields,
  marshalDocumentItem,
  unmarshalTypedItem,
} from "./codec.js";
import {
  type CancellationReason,
  ConditionalCheckFailedException,
  IdempotentParameterMismatchException,
  TransactionCanceledException,
  ValidationException,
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

export interface FirestoreLike {
  collection(name: string): {
    document?(id: string): unknown;
    doc(id: string): {
      get(): Promise<{ readonly exists: boolean; data(): Record<string, unknown> | undefined; readonly id: string }>;
      set(data: Record<string, unknown>): Promise<unknown>;
      delete(): Promise<unknown>;
    };
  };
}

export interface DynamoDBBridgeOptions extends BridgeClientOptions {
  readonly projectId?: string;
  readonly databaseId?: string;
  readonly backendProfile?: "FIRESTORE_ENTERPRISE" | "SPANNER" | "BIGTABLE";
  readonly firestore?: Firestore;
  readonly strictItemLimit?: boolean;
}

export interface BridgeCommand<TInput = Record<string, unknown>> {
  readonly commandName?: string;
  readonly input: TInput;
}

export class PutItemCommand implements BridgeCommand {
  get commandName(): string {
    return "PutItemCommand";
  }
  constructor(readonly input: { TableName: string; Item: Record<string, unknown>; ConditionExpression?: string; ReturnValues?: string }) {}
}
export class GetItemCommand implements BridgeCommand {
  get commandName(): string {
    return "GetItemCommand";
  }
  constructor(readonly input: { TableName: string; Key: Record<string, unknown>; ConsistentRead?: boolean }) {}
}
export class DeleteItemCommand implements BridgeCommand {
  get commandName(): string {
    return "DeleteItemCommand";
  }
  constructor(readonly input: { TableName: string; Key: Record<string, unknown>; ConditionExpression?: string; ReturnValues?: string }) {}
}
export class UpdateItemCommand implements BridgeCommand {
  get commandName(): string {
    return "UpdateItemCommand";
  }
  constructor(
    readonly input: {
      TableName: string;
      Key: Record<string, unknown>;
      UpdateExpression: string;
      ExpressionAttributeNames?: Record<string, string>;
      ExpressionAttributeValues?: Record<string, unknown>;
      ConditionExpression?: string;
      ReturnValues?: string;
    },
  ) {}
}
export class TransactWriteItemsCommand implements BridgeCommand {
  get commandName(): string {
    return "TransactWriteItemsCommand";
  }
  constructor(readonly input: { TransactItems: Record<string, unknown>[]; ClientRequestToken?: string }) {}
}
export class PutCommand extends PutItemCommand {
  override get commandName(): string {
    return "PutCommand";
  }
}
export class GetCommand extends GetItemCommand {
  override get commandName(): string {
    return "GetCommand";
  }
}
export class DeleteCommand extends DeleteItemCommand {
  override get commandName(): string {
    return "DeleteCommand";
  }
}
export class UpdateCommand extends UpdateItemCommand {
  override get commandName(): string {
    return "UpdateCommand";
  }
}

function encodeKeyAv(av: AttributeValueMap[string], isSortKey: boolean): string {
  if (!av || typeof av !== "object" || Array.isArray(av) || Object.keys(av).length !== 1) {
    throw new ValidationException("Key AttributeValue must be a single-key object");
  }
  const obj = av as Record<string, unknown>;
  if ("S" in obj) {
    if (typeof obj["S"] !== "string") {
      throw new ValidationException("Key AttributeValue 'S' must be a string");
    }
    return isSortKey ? encodeOrderedStringKey(obj["S"]) : encodeDocKeyComponent(obj["S"]);
  }
  if ("N" in obj) {
    if (typeof obj["N"] !== "string") {
      throw new ValidationException("Key AttributeValue 'N' must be a string");
    }
    return encodeElen(obj["N"]);
  }
  if ("B" in obj) {
    return Buffer.from(bytesFromValue(obj["B"])).toString("hex");
  }
  throw new ValidationException("Unsupported key AttributeValue type");
}

function keyToDocId(key: AttributeValueMap): string {
  const entries = Object.entries(key);
  if (entries.length === 0) {
    throw new ValidationException("Key cannot be empty");
  }
  if (key["PK"]) {
    const pk = encodeKeyAv(key["PK"], false);
    if (key["SK"]) {
      return `${pk}#~#${encodeKeyAv(key["SK"], true)}`;
    }
    return pk;
  }
  return Object.keys(key)
    .sort()
    .map((k, idx) => encodeKeyAv(key[k]!, idx > 0))
    .join("#~#");
}

function defaultFirestore(opts: DynamoDBBridgeOptions): Firestore {
  if (opts.firestore) {
    return opts.firestore;
  }
  return new AuditedFirestore({
    projectId: opts.projectId ?? "cloud-migration-bridges",
    databaseId: opts.databaseId ?? "(default)",
    ignoreUndefinedProperties: true,
  });
}

function resolveCommandName(command: BridgeCommand): string {
  if (command instanceof PutItemCommand) return "PutItem";
  if (command instanceof GetItemCommand) return "GetItem";
  if (command instanceof DeleteItemCommand) return "DeleteItem";
  if (command instanceof UpdateItemCommand) return "UpdateItem";
  if (command instanceof TransactWriteItemsCommand) return "TransactWriteItems";
  const raw = command.commandName ?? "";
  return raw.replace(/Command$/, "");
}

export class DynamoDBBridgeClient extends BridgeClient<Firestore> {
  readonly projectId?: string;
  readonly databaseId: string;
  readonly backendProfile: string;
  readonly strictItemLimit: boolean;
  private readonly txTokens = new Map<string, string>();

  constructor(options: DynamoDBBridgeOptions = {}) {
    const resolvedMode =
      options.schemaMode !== undefined ? options.schemaMode : schemaModeFromEnv();
    super(defaultFirestore(options), {
      schemaMode: resolvedMode,
      boundAuditActor: options.boundAuditActor,
    });
    this.projectId = options.projectId;
    this.databaseId = options.databaseId ?? "(default)";
    this.backendProfile = options.backendProfile ?? "FIRESTORE_ENTERPRISE";
    this.strictItemLimit = options.strictItemLimit ?? true;
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new DynamoDBBridgeClient({
      projectId: this.projectId,
      databaseId: this.databaseId,
      backendProfile: this.backendProfile as DynamoDBBridgeOptions["backendProfile"],
      firestore: this.native,
      strictItemLimit: this.strictItemLimit,
      schemaMode: this.schemaMode,
      boundAuditActor: actor,
    }) as this;
  }

  private async runWithAuditReason<T>(op: string, table: string, fn: () => Promise<T>): Promise<T> {
    const headers = this.buildAuditHeaders({ srcOp: `dynamodb.${op}`, table });
    const reason = headers.toGRPCMetadata()[METADATA_REQUEST_REASON] ?? "";
    if (!reason) {
      return fn();
    }
    return requestReasonStorage.run(reason, fn);
  }

  private async runTransaction<T>(
    fn: (tx: {
      get: (ref: ReturnType<ReturnType<Firestore["collection"]>["doc"]>) => Promise<FirebaseFirestore.DocumentSnapshot>;
      set: (ref: ReturnType<ReturnType<Firestore["collection"]>["doc"]>, data: Record<string, unknown>) => void;
      delete: (ref: ReturnType<ReturnType<Firestore["collection"]>["doc"]>) => void;
    }) => Promise<T>,
  ): Promise<T> {
    const maybeTx = this.native as unknown as {
      runTransaction?: <R>(updateFn: (t: unknown) => Promise<R>) => Promise<R>;
    };
    if (typeof maybeTx.runTransaction === "function") {
      return maybeTx.runTransaction((t) => fn(t as Parameters<typeof fn>[0]));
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

  async send(command: BridgeCommand): Promise<Record<string, unknown>> {
    const op = resolveCommandName(command);
    const input = command.input;
    const tableName = typeof input["TableName"] === "string" ? input["TableName"] : "";

    return this.runWithAuditReason(op || "Unknown", tableName || "<transaction>", async () => {
      switch (op) {
        case "PutItem":
          return this.putItem(input as PutItemCommand["input"]);
        case "GetItem":
          return this.getItem(input as GetItemCommand["input"]);
        case "DeleteItem":
          return this.deleteItem(input as DeleteItemCommand["input"]);
        case "UpdateItem":
          return this.updateItem(input as UpdateItemCommand["input"]);
        case "TransactWriteItems":
          return this.transactWriteItems(input as TransactWriteItemsCommand["input"]);
        default:
          throw new ValidationException(`Unsupported DynamoDB command: ${command.commandName ?? command.constructor.name}`);
      }
    });
  }

  private async putItem(input: PutItemCommand["input"]): Promise<Record<string, unknown>> {
    const item = input.Item as AttributeValueMap;
    if (!item || Object.keys(item).length === 0) {
      throw new ValidationException("Item cannot be empty");
    }
    const pkPart = item["PK"] ? { PK: item["PK"], ...(item["SK"] ? { SK: item["SK"] } : {}) } : item;
    const docRef = this.native.collection(input.TableName).doc(keyToDocId(pkPart));
    const fields = itemToDocumentFields(item, this.schemaMode, this.strictItemLimit);

    let oldItem: AttributeValueMap | undefined;
    if (input.ConditionExpression || input.ReturnValues === "ALL_OLD") {
      oldItem = await this.runTransaction(async (tx) => {
        const snap = await tx.get(docRef);
        const prev = snap.exists ? documentFieldsToItem(snap.data() ?? {}) : undefined;
        if (input.ConditionExpression) {
          const cond = input.ConditionExpression.replace(/\s+/g, "");
          if (cond.includes("attribute_not_exists(") && snap.exists) {
            throw new ConditionalCheckFailedException("The conditional request failed", prev);
          }
          if (cond.includes("attribute_exists(") && !snap.exists) {
            throw new ConditionalCheckFailedException("The conditional request failed");
          }
        }
        tx.set(docRef, fields);
        return prev;
      });
    } else {
      await docRef.set(fields);
    }

    const out: Record<string, unknown> = { $metadata: { httpStatusCode: 200 } };
    if (input.ReturnValues === "ALL_OLD" && oldItem) {
      out["Attributes"] = oldItem;
    }
    return out;
  }

  private async getItem(input: GetItemCommand["input"]): Promise<Record<string, unknown>> {
    const docRef = this.native.collection(input.TableName).doc(keyToDocId(input.Key as AttributeValueMap));
    const snap = await docRef.get();
    const out: Record<string, unknown> = { $metadata: { httpStatusCode: 200 } };
    if (snap.exists) {
      out["Item"] = documentFieldsToItem(snap.data() ?? {});
    }
    return out;
  }

  private async deleteItem(input: DeleteItemCommand["input"]): Promise<Record<string, unknown>> {
    const docRef = this.native.collection(input.TableName).doc(keyToDocId(input.Key as AttributeValueMap));
    let oldItem: AttributeValueMap | undefined;
    if (input.ConditionExpression || input.ReturnValues === "ALL_OLD") {
      oldItem = await this.runTransaction(async (tx) => {
        const snap = await tx.get(docRef);
        const prev = snap.exists ? documentFieldsToItem(snap.data() ?? {}) : undefined;
        if (input.ConditionExpression?.replace(/\s+/g, "").includes("attribute_exists(") && !snap.exists) {
          throw new ConditionalCheckFailedException("The conditional request failed");
        }
        if (snap.exists) {
          tx.delete(docRef);
        }
        return prev;
      });
    } else {
      await docRef.delete();
    }
    const out: Record<string, unknown> = { $metadata: { httpStatusCode: 200 } };
    if (input.ReturnValues === "ALL_OLD" && oldItem) {
      out["Attributes"] = oldItem;
    }
    return out;
  }

  private async updateItem(input: UpdateItemCommand["input"]): Promise<Record<string, unknown>> {
    const docRef = this.native.collection(input.TableName).doc(keyToDocId(input.Key as AttributeValueMap));
    const { oldItem, current } = await this.runTransaction(async (tx) => {
      const snap = await tx.get(docRef);
      const prev = snap.exists ? documentFieldsToItem(snap.data() ?? {}) : undefined;
      if (input.ConditionExpression?.replace(/\s+/g, "").includes("attribute_exists(") && !snap.exists) {
        throw new ConditionalCheckFailedException("The conditional request failed");
      }
      const next: AttributeValueMap = prev
        ? { ...prev }
        : { ...(input.Key as AttributeValueMap) };
      const expr = input.UpdateExpression.trim();
      if (expr.toUpperCase().startsWith("SET ")) {
        const body = expr.slice(4);
        const names = input.ExpressionAttributeNames ?? {};
        const vals = (input.ExpressionAttributeValues ?? {}) as AttributeValueMap;
        for (const clause of body.split(",")) {
          const eq = clause.indexOf("=");
          if (eq < 0) throw new ValidationException(`Invalid SET clause: ${clause}`);
          const lhs = clause.slice(0, eq).trim();
          const rhs = clause.slice(eq + 1).trim();
          const attr = names[lhs] ?? lhs;
          const val = vals[rhs];
          if (!val) throw new ValidationException(`Missing value ${rhs}`);
          next[attr] = val;
        }
      }
      tx.set(docRef, itemToDocumentFields(next, this.schemaMode, this.strictItemLimit));
      return { oldItem: prev, current: next };
    });

    const out: Record<string, unknown> = { $metadata: { httpStatusCode: 200 } };
    if (input.ReturnValues === "ALL_NEW") {
      out["Attributes"] = current;
    } else if (input.ReturnValues === "ALL_OLD" && oldItem) {
      out["Attributes"] = oldItem;
    }
    return out;
  }

  private async transactWriteItems(input: TransactWriteItemsCommand["input"]): Promise<Record<string, unknown>> {
    const canonical = JSON.stringify(input.TransactItems);
    if (input.ClientRequestToken) {
      const prev = this.txTokens.get(input.ClientRequestToken);
      if (prev !== undefined) {
        if (prev !== canonical) {
          throw new IdempotentParameterMismatchException();
        }
        return { $metadata: { httpStatusCode: 200 } };
      }
    }

    await this.runTransaction(async (tx) => {
      const reasons: CancellationReason[] = [];
      let failed = false;
      const writes: Array<{ ref: ReturnType<ReturnType<Firestore["collection"]>["doc"]>; fields?: Record<string, unknown> }> = [];
      for (const entry of input.TransactItems) {
        const put = entry["Put"] as { TableName: string; Item: AttributeValueMap; ConditionExpression?: string } | undefined;
        if (put) {
          if (!put.Item || Object.keys(put.Item).length === 0) {
            throw new ValidationException("Item cannot be empty");
          }
          const keyMap: AttributeValueMap = put.Item["PK"]
            ? { PK: put.Item["PK"], ...(put.Item["SK"] ? { SK: put.Item["SK"] } : {}) }
            : put.Item;
          const id = keyToDocId(keyMap);
          const ref = this.native.collection(put.TableName).doc(id);
          const snap = await tx.get(ref);
          if (put.ConditionExpression?.replace(/\s+/g, "").includes("attribute_not_exists(") && snap.exists) {
            failed = true;
            reasons.push({ Code: "ConditionalCheckFailed", Item: documentFieldsToItem(snap.data() ?? {}) });
          } else {
            reasons.push({ Code: "None" });
            writes.push({
              ref,
              fields: itemToDocumentFields(put.Item, this.schemaMode, this.strictItemLimit),
            });
          }
          continue;
        }
        const del = entry["Delete"] as { TableName: string; Key: AttributeValueMap } | undefined;
        if (del) {
          const ref = this.native.collection(del.TableName).doc(keyToDocId(del.Key));
          reasons.push({ Code: "None" });
          writes.push({ ref });
          continue;
        }
        throw new ValidationException("Unsupported TransactWriteItems entry");
      }
      if (failed) {
        throw new TransactionCanceledException("Transaction cancelled", reasons);
      }
      for (const w of writes) {
        if (w.fields) {
          tx.set(w.ref, w.fields);
        } else {
          tx.delete(w.ref);
        }
      }
    });

    if (input.ClientRequestToken) {
      this.txTokens.set(input.ClientRequestToken, canonical);
    }
    return { $metadata: { httpStatusCode: 200 } };
  }
}

export class DynamoDBBridgeDocumentClient extends BridgeClient<Firestore> {
  private readonly rawClient: DynamoDBBridgeClient;

  private constructor(rawClient: DynamoDBBridgeClient) {
    super(rawClient.native, {
      schemaMode: rawClient.schemaMode,
      boundAuditActor: rawClient.boundAuditActor,
    });
    this.rawClient = rawClient;
  }

  static from(options: DynamoDBBridgeOptions = {}): DynamoDBBridgeDocumentClient {
    return new DynamoDBBridgeDocumentClient(new DynamoDBBridgeClient(options));
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new DynamoDBBridgeDocumentClient(this.rawClient.forAuditActor(actor)) as this;
  }

  async send(command: BridgeCommand): Promise<Record<string, unknown>> {
    const op = resolveCommandName(command);
    const input = { ...command.input };
    if (input["Item"] && typeof input["Item"] === "object") {
      input["Item"] = marshalDocumentItem(input["Item"] as Record<string, unknown>);
    }
    if (input["Key"] && typeof input["Key"] === "object") {
      input["Key"] = marshalDocumentItem(input["Key"] as Record<string, unknown>);
    }
    if (input["ExpressionAttributeValues"] && typeof input["ExpressionAttributeValues"] === "object") {
      input["ExpressionAttributeValues"] = marshalDocumentItem(
        input["ExpressionAttributeValues"] as Record<string, unknown>,
      );
    }
    const resp = await this.rawClient.send(
      Object.assign(Object.create(Object.getPrototypeOf(command) as object), { input }) as BridgeCommand,
    );
    if (op === "GetItem") {
      if (resp["Item"] && typeof resp["Item"] === "object") {
        resp["Item"] = unmarshalTypedItem(resp["Item"] as AttributeValueMap);
      }
    }
    if (resp["Attributes"] && typeof resp["Attributes"] === "object") {
      resp["Attributes"] = unmarshalTypedItem(resp["Attributes"] as AttributeValueMap);
    }
    return resp;
  }
}
