import { AsyncLocalStorage } from "node:async_hooks";
import {
  type AuditActor,
  BridgeClient,
  type BridgeClientOptions,
  BridgeKernelError,
  type CompileResult,
  METADATA_REQUEST_REASON,
  SchemaMode,
  compileQuery,
  evalChunkedResidualScan,
  evalResidualBatch,
  getMaxResidualScanDocs,
  schemaModeFromEnv,
  setOwnProperty,
} from "@cloud-migration-bridges/core";
import { Firestore } from "@google-cloud/firestore";
import {
  type AttributeValueMap,
  type DynamoAttributeValue,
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
  DynamoDBBridgeError,
  IdempotentParameterMismatchException,
  TransactionCanceledException,
  ValidationException,
} from "./errors.js";
import { applyUpdateExpression } from "./updateExpr.js";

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
  data(): Record<string, unknown> | undefined;
  readonly id: string;
}

export interface FirestoreLike {
  collection(name: string): {
    document?(id: string): unknown;
    doc(id: string): {
      get(): Promise<FirestoreDocSnapLike>;
      set(data: Record<string, unknown>): Promise<unknown>;
      delete(): Promise<unknown>;
    };
    get?(): Promise<{ docs: FirestoreDocSnapLike[] }>;
  };
}

export interface DynamoKeyAttrSchema {
  readonly name: string;
  readonly type: "S" | "N" | "B";
}

export interface DynamoIndexSchema {
  readonly name?: string;
  readonly projectionType?: string;
  readonly nonKeyAttributes?: readonly string[];
  readonly pk: DynamoKeyAttrSchema;
  readonly sk?: DynamoKeyAttrSchema;
}

export interface DynamoTableSchema {
  readonly name: string;
  readonly pk: DynamoKeyAttrSchema;
  readonly sk?: DynamoKeyAttrSchema;
  readonly gsis?: Readonly<Record<string, DynamoIndexSchema>>;
  readonly lsis?: Readonly<Record<string, DynamoIndexSchema>>;
}

export interface DynamoDBBridgeOptions extends BridgeClientOptions {
  readonly projectId?: string;
  readonly databaseId?: string;
  readonly backendProfile?: "FIRESTORE_ENTERPRISE" | "SPANNER" | "BIGTABLE";
  readonly firestore?: Firestore;
  readonly strictItemLimit?: boolean;
  readonly tableSchemas?: Readonly<Record<string, DynamoTableSchema>>;
}

export interface BridgeCommand<TInput = Record<string, unknown>> {
  readonly commandName?: string;
  readonly input: TInput;
}

export class PutItemCommand implements BridgeCommand {
  get commandName(): string {
    return "PutItemCommand";
  }
  constructor(
    readonly input: {
      TableName: string;
      Item: Record<string, unknown>;
      ConditionExpression?: string;
      ExpressionAttributeNames?: Record<string, string>;
      ExpressionAttributeValues?: Record<string, unknown>;
      ReturnValues?: string;
    },
  ) {}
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
  constructor(
    readonly input: {
      TableName: string;
      Key: Record<string, unknown>;
      ConditionExpression?: string;
      ExpressionAttributeNames?: Record<string, string>;
      ExpressionAttributeValues?: Record<string, unknown>;
      ReturnValues?: string;
    },
  ) {}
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
export class QueryCommand implements BridgeCommand {
  get commandName(): string {
    return "QueryCommand";
  }
  constructor(
    readonly input: {
      TableName: string;
      IndexName?: string;
      KeyConditionExpression?: string;
      FilterExpression?: string;
      ProjectionExpression?: string;
      ExpressionAttributeNames?: Record<string, string>;
      ExpressionAttributeValues?: Record<string, unknown>;
      ExclusiveStartKey?: Record<string, unknown>;
      Limit?: number;
      ScanIndexForward?: boolean;
      Select?: string;
      TableSchema?: DynamoTableSchema;
    },
  ) {}
}
export class ScanCommand implements BridgeCommand {
  get commandName(): string {
    return "ScanCommand";
  }
  constructor(
    readonly input: {
      TableName: string;
      IndexName?: string;
      FilterExpression?: string;
      ProjectionExpression?: string;
      ExpressionAttributeNames?: Record<string, string>;
      ExpressionAttributeValues?: Record<string, unknown>;
      ExclusiveStartKey?: Record<string, unknown>;
      Limit?: number;
      Select?: string;
      TableSchema?: DynamoTableSchema;
    },
  ) {}
}
export class ExecuteStatementCommand implements BridgeCommand {
  get commandName(): string {
    return "ExecuteStatementCommand";
  }
  constructor(
    readonly input: {
      Statement: string;
      Parameters?: unknown[];
      TableName?: string;
      TableSchema?: DynamoTableSchema;
      Limit?: number;
    },
  ) {}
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

function mapKernelErrorToDdb(err: unknown): Error {
  if (err instanceof DynamoDBBridgeError) {
    return err;
  }
  if (err instanceof BridgeKernelError) {
    if (err.code === "ConditionalCheckFailedException" || err.httpStatus === 412) {
      return new ConditionalCheckFailedException(err.message, undefined, err.errorOrigin);
    }
    return new ValidationException(err.message, err.errorOrigin);
  }
  return err instanceof Error ? err : new ValidationException(String(err));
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

function extractKeyFromItem(item: AttributeValueMap): AttributeValueMap {
  if (item["PK"]) {
    return { PK: item["PK"], ...(item["SK"] ? { SK: item["SK"] } : {}) };
  }
  if (item["pk"]) {
    return { pk: item["pk"], ...(item["sk"] ? { sk: item["sk"] } : {}) };
  }
  return item;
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
  if (key["pk"]) {
    const pk = encodeKeyAv(key["pk"], false);
    if (key["sk"]) {
      return `${pk}#~#${encodeKeyAv(key["sk"], true)}`;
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
  if (command instanceof QueryCommand) return "Query";
  if (command instanceof ScanCommand) return "Scan";
  if (command instanceof ExecuteStatementCommand) return "ExecuteStatement";
  const raw = command.commandName ?? "";
  return raw.replace(/Command$/, "");
}

const PARTIQL_FROM_RE = /\bFROM\s+(?:"([^"]+)"|([A-Za-z_][A-Za-z0-9_-]*))/i;

function extractPartiqlTableName(statement: string): string {
  const match = PARTIQL_FROM_RE.exec(statement);
  if (!match) return "";
  return match[1] || match[2] || "";
}

function inferTableSchema(tableName: string, docs: readonly AttributeValueMap[]): DynamoTableSchema {
  const first = docs[0];
  if (first) {
    const pkName = "PK" in first ? "PK" : "pk" in first ? "pk" : undefined;
    const skName = "SK" in first ? "SK" : "sk" in first ? "sk" : undefined;
    if (pkName) {
      const pkAv = first[pkName] as Record<string, unknown>;
      const pkType = ("N" in pkAv ? "N" : "B" in pkAv ? "B" : "S") as "S" | "N" | "B";
      let sk: DynamoKeyAttrSchema | undefined;
      if (skName) {
        const skAv = first[skName] as Record<string, unknown>;
        sk = { name: skName, type: ("N" in skAv ? "N" : "B" in skAv ? "B" : "S") as "S" | "N" | "B" };
      }
      return { name: tableName, pk: { name: pkName, type: pkType }, ...(sk ? { sk } : {}) };
    }
  }
  return { name: tableName, pk: { name: "pk", type: "S" }, sk: { name: "sk", type: "S" } };
}

function subsetAliases(
  expr: string,
  names?: Record<string, string>,
  values?: Record<string, unknown>,
): { names?: Record<string, string>; values?: Record<string, unknown> } {
  let subNames: Record<string, string> | undefined;
  if (names) {
    const out: Record<string, string> = {};
    for (const [k, v] of Object.entries(names)) {
      if (expr.includes(k)) out[k] = v;
    }
    if (Object.keys(out).length > 0) subNames = out;
  }
  let subVals: Record<string, unknown> | undefined;
  if (values) {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(values)) {
      if (expr.includes(k)) out[k] = v;
    }
    if (Object.keys(out).length > 0) subVals = out;
  }
  return { names: subNames, values: subVals };
}

function applySimpleProjection(item: AttributeValueMap, projection: string, names?: Record<string, string>): AttributeValueMap {
  const parts = projection
    .split(",")
    .map((p) => p.trim())
    .filter((p) => p.length > 0);
  if (parts.length === 0) return item;
  const out: AttributeValueMap = {};
  for (const part of parts) {
    const top = part.split(".")[0]?.split("[")[0]?.trim() ?? "";
    const resolved = names?.[top] ?? top;
    if (resolved && Object.prototype.hasOwnProperty.call(item, resolved)) {
      setOwnProperty(out, resolved, item[resolved]!);
    }
  }
  return out;
}

export class DynamoDBBridgeClient extends BridgeClient<Firestore> {
  readonly projectId?: string;
  readonly databaseId: string;
  readonly backendProfile: string;
  readonly strictItemLimit: boolean;
  private readonly tableSchemas: Readonly<Record<string, DynamoTableSchema>>;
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
    this.tableSchemas = options.tableSchemas ?? {};
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new DynamoDBBridgeClient({
      projectId: this.projectId,
      databaseId: this.databaseId,
      backendProfile: this.backendProfile as DynamoDBBridgeOptions["backendProfile"],
      firestore: this.native,
      strictItemLimit: this.strictItemLimit,
      tableSchemas: this.tableSchemas,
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

  private evaluateCondition(
    conditionExpression: string,
    existingItem: AttributeValueMap | undefined,
    names?: Record<string, string>,
    values?: Record<string, unknown>,
  ): boolean {
    try {
      const res = evalResidualBatch({
        dialect: "ddb-expr",
        query: conditionExpression,
        ...(names !== undefined ? { names } : {}),
        ...(values !== undefined ? { values } : {}),
        schemaMode: this.schemaMode,
        wireItems: true,
        docs: [existingItem ?? {}],
      });
      return res.kind === "indices" && res.indices.length === 1;
    } catch (err) {
      throw mapKernelErrorToDdb(err);
    }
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
        case "Query":
          return this.query(input as QueryCommand["input"]);
        case "Scan":
          return this.scan(input as ScanCommand["input"]);
        case "ExecuteStatement":
          return this.executeStatement(input as ExecuteStatementCommand["input"]);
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
    const pkPart = extractKeyFromItem(item);
    const docRef = this.native.collection(input.TableName).doc(keyToDocId(pkPart));
    const fields = itemToDocumentFields(item, this.schemaMode, this.strictItemLimit);

    let oldItem: AttributeValueMap | undefined;
    if (input.ConditionExpression || input.ReturnValues === "ALL_OLD") {
      oldItem = await this.runTransaction(async (tx) => {
        const snap = await tx.get(docRef);
        const prev = snap.exists ? documentFieldsToItem(snap.data() ?? {}) : undefined;
        if (input.ConditionExpression) {
          const ok = this.evaluateCondition(
            input.ConditionExpression,
            prev,
            input.ExpressionAttributeNames,
            input.ExpressionAttributeValues,
          );
          if (!ok) {
            throw new ConditionalCheckFailedException("The conditional request failed", prev);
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
        if (input.ConditionExpression) {
          const ok = this.evaluateCondition(
            input.ConditionExpression,
            prev,
            input.ExpressionAttributeNames,
            input.ExpressionAttributeValues,
          );
          if (!ok) {
            throw new ConditionalCheckFailedException("The conditional request failed", prev);
          }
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
      if (input.ConditionExpression) {
        const condAliases = subsetAliases(
          input.ConditionExpression,
          input.ExpressionAttributeNames,
          input.ExpressionAttributeValues,
        );
        const ok = this.evaluateCondition(
          input.ConditionExpression,
          prev,
          condAliases.names,
          condAliases.values,
        );
        if (!ok) {
          throw new ConditionalCheckFailedException("The conditional request failed", prev);
        }
      }
      const base: AttributeValueMap = prev
        ? { ...prev }
        : { ...(input.Key as AttributeValueMap) };
      const next = applyUpdateExpression(
        base,
        input.UpdateExpression,
        input.ExpressionAttributeNames ?? {},
        (input.ExpressionAttributeValues ?? {}) as Record<string, DynamoAttributeValue>,
      );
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
        const put = entry["Put"] as
          | {
              TableName: string;
              Item: AttributeValueMap;
              ConditionExpression?: string;
              ExpressionAttributeNames?: Record<string, string>;
              ExpressionAttributeValues?: Record<string, unknown>;
            }
          | undefined;
        if (put) {
          if (!put.Item || Object.keys(put.Item).length === 0) {
            throw new ValidationException("Item cannot be empty");
          }
          const keyMap = extractKeyFromItem(put.Item);
          const id = keyToDocId(keyMap);
          const ref = this.native.collection(put.TableName).doc(id);
          const snap = await tx.get(ref);
          const prev = snap.exists ? documentFieldsToItem(snap.data() ?? {}) : undefined;
          let condOk = true;
          if (put.ConditionExpression) {
            condOk = this.evaluateCondition(
              put.ConditionExpression,
              prev,
              put.ExpressionAttributeNames,
              put.ExpressionAttributeValues,
            );
          }
          if (!condOk) {
            failed = true;
            reasons.push({ Code: "ConditionalCheckFailed", ...(prev ? { Item: prev } : {}) });
          } else {
            reasons.push({ Code: "None" });
            writes.push({
              ref,
              fields: itemToDocumentFields(put.Item, this.schemaMode, this.strictItemLimit),
            });
          }
          continue;
        }
        const del = entry["Delete"] as
          | {
              TableName: string;
              Key: AttributeValueMap;
              ConditionExpression?: string;
              ExpressionAttributeNames?: Record<string, string>;
              ExpressionAttributeValues?: Record<string, unknown>;
            }
          | undefined;
        if (del) {
          const ref = this.native.collection(del.TableName).doc(keyToDocId(del.Key));
          const snap = await tx.get(ref);
          const prev = snap.exists ? documentFieldsToItem(snap.data() ?? {}) : undefined;
          let condOk = true;
          if (del.ConditionExpression) {
            condOk = this.evaluateCondition(
              del.ConditionExpression,
              prev,
              del.ExpressionAttributeNames,
              del.ExpressionAttributeValues,
            );
          }
          if (!condOk) {
            failed = true;
            reasons.push({ Code: "ConditionalCheckFailed", ...(prev ? { Item: prev } : {}) });
          } else {
            reasons.push({ Code: "None" });
            writes.push({ ref });
          }
          continue;
        }
        const check = entry["ConditionCheck"] as
          | {
              TableName: string;
              Key: AttributeValueMap;
              ConditionExpression: string;
              ExpressionAttributeNames?: Record<string, string>;
              ExpressionAttributeValues?: Record<string, unknown>;
            }
          | undefined;
        if (check) {
          const ref = this.native.collection(check.TableName).doc(keyToDocId(check.Key));
          const snap = await tx.get(ref);
          const prev = snap.exists ? documentFieldsToItem(snap.data() ?? {}) : undefined;
          const condOk = this.evaluateCondition(
            check.ConditionExpression,
            prev,
            check.ExpressionAttributeNames,
            check.ExpressionAttributeValues,
          );
          if (!condOk) {
            failed = true;
            reasons.push({ Code: "ConditionalCheckFailed", ...(prev ? { Item: prev } : {}) });
          } else {
            reasons.push({ Code: "None" });
          }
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

  private async loadTableWireItems(tableName: string): Promise<AttributeValueMap[]> {
    const col = this.native.collection(tableName) as unknown as {
      get?(): Promise<{ docs: FirestoreDocSnapLike[] }>;
    };
    const snapList = col.get ? (await col.get()).docs : [];
    const items: AttributeValueMap[] = [];
    for (const snap of snapList) {
      if (!snap.exists) continue;
      const data = snap.data();
      if (!data) continue;
      items.push(documentFieldsToItem(data));
    }
    return items;
  }

  private async query(input: QueryCommand["input"]): Promise<Record<string, unknown>> {
    const allItems = await this.loadTableWireItems(input.TableName);
    const schema = input.TableSchema ?? this.tableSchemas[input.TableName] ?? inferTableSchema(input.TableName, allItems);
    const maxScanDocs = getMaxResidualScanDocs();

    let compiled: CompileResult;
    try {
      compiled = compileQuery({
        dialect: "ddb-expr",
        query: input.FilterExpression ?? "",
        tableSchema: schema as unknown as Record<string, unknown>,
        ...(input.IndexName !== undefined ? { indexName: input.IndexName } : {}),
        ...(input.KeyConditionExpression !== undefined ? { keyCondition: input.KeyConditionExpression } : {}),
        ...(input.ProjectionExpression !== undefined ? { projection: input.ProjectionExpression } : {}),
        ...(input.ExpressionAttributeNames !== undefined ? { names: input.ExpressionAttributeNames } : {}),
        ...(input.ExpressionAttributeValues !== undefined ? { values: input.ExpressionAttributeValues } : {}),
        ...(input.ExclusiveStartKey !== undefined ? { exclusiveStartKey: input.ExclusiveStartKey } : {}),
        ...(input.Limit !== undefined ? { limit: input.Limit } : {}),
        ...(input.ScanIndexForward !== undefined ? { scanForward: input.ScanIndexForward } : {}),
        ...(input.Select !== undefined ? { select: input.Select } : {}),
        schemaMode: this.schemaMode,
        maxScanDocs,
      });
    } catch (err) {
      throw mapKernelErrorToDdb(err);
    }

    let candidates = allItems;
    if (input.KeyConditionExpression) {
      const kcAliases = subsetAliases(
        input.KeyConditionExpression,
        input.ExpressionAttributeNames,
        input.ExpressionAttributeValues,
      );
      try {
        const kcRes = evalChunkedResidualScan<AttributeValueMap>({
          dialect: "ddb-expr",
          query: input.KeyConditionExpression,
          names: kcAliases.names,
          values: kcAliases.values,
          schemaMode: this.schemaMode,
          wireItems: true,
          docs: allItems,
          maxScanDocs,
        });
        candidates = kcRes.items;
      } catch (err) {
        throw mapKernelErrorToDdb(err);
      }
    }

    const skName = schema.sk?.name;
    if (skName) {
      const fwd = input.ScanIndexForward ?? true;
      candidates = [...candidates].sort((a, b) => {
        const av = a[skName];
        const bv = b[skName];
        if (!av || !bv) return 0;
        if ("S" in av && "S" in bv) {
          return fwd ? av.S.localeCompare(bv.S) : bv.S.localeCompare(av.S);
        }
        if ("N" in av && "N" in bv) {
          const cmp = Number(av.N) - Number(bv.N);
          return fwd ? cmp : -cmp;
        }
        return 0;
      });
    }

    if (input.Limit !== undefined && input.Limit > 0 && candidates.length > input.Limit) {
      candidates = candidates.slice(0, input.Limit);
    }

    const scannedCount = candidates.length;
    let matched = candidates;
    if (input.FilterExpression) {
      const fltAliases = subsetAliases(
        input.FilterExpression,
        input.ExpressionAttributeNames,
        input.ExpressionAttributeValues,
      );
      try {
        matched = evalChunkedResidualScan<AttributeValueMap>({
          dialect: "ddb-expr",
          query: input.FilterExpression,
          compileResult: compiled,
          names: fltAliases.names,
          values: fltAliases.values,
          schemaMode: this.schemaMode,
          wireItems: true,
          docs: candidates,
          maxScanDocs,
        }).items;
      } catch (err) {
        throw mapKernelErrorToDdb(err);
      }
    } else if (maxScanDocs > 0 && candidates.length > maxScanDocs) {
      throw new ValidationException(
        `Query residual scan exceeded BRIDGE_MAX_RESIDUAL_SCAN_DOCS (${maxScanDocs}); add a partition key or selective indexed predicate.`,
        "bridge-semantic-strict",
      );
    }

    if (input.ProjectionExpression && input.Select !== "COUNT") {
      matched = matched.map((it) =>
        applySimpleProjection(it, input.ProjectionExpression!, input.ExpressionAttributeNames),
      );
    }

    if (input.Select === "COUNT") {
      return {
        $metadata: { httpStatusCode: 200 },
        Count: matched.length,
        ScannedCount: scannedCount,
      };
    }

    return {
      $metadata: { httpStatusCode: 200 },
      Items: matched,
      Count: matched.length,
      ScannedCount: scannedCount,
    };
  }

  private async scan(input: ScanCommand["input"]): Promise<Record<string, unknown>> {
    const allItems = await this.loadTableWireItems(input.TableName);
    const schema = input.TableSchema ?? this.tableSchemas[input.TableName] ?? inferTableSchema(input.TableName, allItems);
    const maxScanDocs = getMaxResidualScanDocs();

    let compiled: CompileResult;
    try {
      compiled = compileQuery({
        dialect: "ddb-expr",
        query: input.FilterExpression ?? "",
        tableSchema: schema as unknown as Record<string, unknown>,
        ...(input.IndexName !== undefined ? { indexName: input.IndexName } : {}),
        ...(input.ProjectionExpression !== undefined ? { projection: input.ProjectionExpression } : {}),
        ...(input.ExpressionAttributeNames !== undefined ? { names: input.ExpressionAttributeNames } : {}),
        ...(input.ExpressionAttributeValues !== undefined ? { values: input.ExpressionAttributeValues } : {}),
        ...(input.ExclusiveStartKey !== undefined ? { exclusiveStartKey: input.ExclusiveStartKey } : {}),
        ...(input.Limit !== undefined ? { limit: input.Limit } : {}),
        ...(input.Select !== undefined ? { select: input.Select } : {}),
        schemaMode: this.schemaMode,
        maxScanDocs,
      });
    } catch (err) {
      throw mapKernelErrorToDdb(err);
    }

    const candidates =
      input.Limit !== undefined && input.Limit > 0 ? allItems.slice(0, input.Limit) : allItems;
    const scannedCount = candidates.length;

    let matched = candidates;
    if (input.FilterExpression) {
      const fltAliases = subsetAliases(
        input.FilterExpression,
        input.ExpressionAttributeNames,
        input.ExpressionAttributeValues,
      );
      try {
        matched = evalChunkedResidualScan<AttributeValueMap>({
          dialect: "ddb-expr",
          query: input.FilterExpression,
          compileResult: compiled,
          names: fltAliases.names,
          values: fltAliases.values,
          schemaMode: this.schemaMode,
          wireItems: true,
          docs: candidates,
          maxScanDocs,
        }).items;
      } catch (err) {
        throw mapKernelErrorToDdb(err);
      }
    } else if (maxScanDocs > 0 && candidates.length > maxScanDocs) {
      throw new ValidationException(
        `Query residual scan exceeded BRIDGE_MAX_RESIDUAL_SCAN_DOCS (${maxScanDocs}); add a partition key or selective indexed predicate.`,
        "bridge-semantic-strict",
      );
    }

    if (input.ProjectionExpression && input.Select !== "COUNT") {
      matched = matched.map((it) =>
        applySimpleProjection(it, input.ProjectionExpression!, input.ExpressionAttributeNames),
      );
    }

    if (input.Select === "COUNT") {
      return {
        $metadata: { httpStatusCode: 200 },
        Count: matched.length,
        ScannedCount: scannedCount,
      };
    }

    return {
      $metadata: { httpStatusCode: 200 },
      Items: matched,
      Count: matched.length,
      ScannedCount: scannedCount,
    };
  }

  private async executeStatement(input: ExecuteStatementCommand["input"]): Promise<Record<string, unknown>> {
    const maxScanDocs = getMaxResidualScanDocs();
    let compiled: CompileResult;
    try {
      compiled = compileQuery({
        dialect: "ddb-partiql",
        query: input.Statement,
        ...(input.Parameters !== undefined ? { params: input.Parameters } : {}),
        ...(input.TableSchema !== undefined
          ? { tableSchema: input.TableSchema as unknown as Record<string, unknown> }
          : input.TableName !== undefined
            ? { table: input.TableName }
            : {}),
        schemaMode: this.schemaMode,
        maxScanDocs,
      });
    } catch (err) {
      throw mapKernelErrorToDdb(err);
    }

    const tableName =
      input.TableName ||
      compiled.pushdownPlan.query.collection ||
      input.TableSchema?.name ||
      extractPartiqlTableName(input.Statement);
    if (!tableName) {
      return { $metadata: { httpStatusCode: 200 }, Items: [] };
    }

    const allItems = await this.loadTableWireItems(tableName);
    let matched: AttributeValueMap[];
    try {
      matched = evalChunkedResidualScan<AttributeValueMap>({
        dialect: "ddb-partiql",
        query: input.Statement,
        compileResult: compiled,
        ...(input.Parameters !== undefined ? { params: input.Parameters } : {}),
        schemaMode: this.schemaMode,
        wireItems: true,
        docs: allItems,
        maxScanDocs,
      }).items;
    } catch (err) {
      throw mapKernelErrorToDdb(err);
    }

    if (input.Limit !== undefined && input.Limit > 0 && matched.length > input.Limit) {
      matched = matched.slice(0, input.Limit);
    }

    return {
      $metadata: { httpStatusCode: 200 },
      Items: matched,
    };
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
    if (input["ExclusiveStartKey"] && typeof input["ExclusiveStartKey"] === "object") {
      input["ExclusiveStartKey"] = marshalDocumentItem(
        input["ExclusiveStartKey"] as Record<string, unknown>,
      );
    }
    if (Array.isArray(input["Parameters"])) {
      const wrapped = marshalDocumentItem(
        Object.fromEntries(input["Parameters"].map((p, idx) => [`p${idx}`, p])),
      );
      input["Parameters"] = input["Parameters"].map((_, idx) => wrapped[`p${idx}`]);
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
    if (Array.isArray(resp["Items"])) {
      resp["Items"] = (resp["Items"] as AttributeValueMap[]).map((it) => unmarshalTypedItem(it));
    }
    return resp;
  }
}
