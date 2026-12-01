# `querycore/abi` — WASI Reactor Linear-Memory ABI & Wire Specification

This document specifies the binary ABI exposed by `sdks/wasm/bridge-kernel.wasm` (built from `bridges/pkg/querycore/cmd/wasmkernel` on Go `1.24` with `GOOS=wasip1 GOARCH=wasm -buildmode=c-shared -ldflags="-s -w"` + `wasm-opt -O3`) for Wave 2 host runtimes (**Python `wasmtime`**, **Node.js `WebAssembly` + `node:wasi`**, **Java `wasmtime-java` / Chicory**, and **.NET `Wasmtime`**).

---

## 1. WASI Reactor Lifecycle & GC Tuning

- **Reactor initialization:** Call `_initialize()` once immediately after instantiating the Wasm module (do **not** call `_start`).
- **Recommended WASI env vars (Speedup #6):** Pass `GOGC=200` and `GOMEMLIMIT=64MiB` (or host-appropriate cap) in the WASI environment on `KernelPool` instantiation to minimize Go GC pauses.
- **Concurrency:** Each Wasm instance is single-threaded; host runtimes should manage a bounded `KernelPool` (`min(NumCPU, 8)` instances).

---

## 2. Exported `//go:wasmexport` Symbols

| Symbol | Signature | Description |
|---|---|---|
| `get_scratch_buf` | `() -> uint32` | Returns linear-memory pointer to the static **64 KiB** (`65536`-byte) scratch buffer. |
| `alloc` | `(size uint32) -> uint32` | Allocates and pins a `size`-byte buffer in Go linear memory (fallback for payloads `> 64 KiB`). Returns `0` if `size == 0`. |
| `free` | `(ptr uint32)` | Unpins an allocation from `alloc`. `free(0)` and `free(scratchPtr)` are safe no-ops. |
| `live_alloc_count` | `() -> uint32` | Diagnostic count of currently pinned allocations (must remain `0` across sustained calls). |
| `compile_query` | `(inPtr uint32, inLen uint32) -> uint64` | Compiles a query into a `PushdownPlan`, `ReferencedFields[]`, `SelectKind`, and `ASTKey`. |
| `eval_residual_batch` | `(inPtr uint32, inLen uint32) -> uint64` | Evaluates a residual filter/query over projected documents or raw UTF-8 JSON slices. |
| `eval_cosmos_patch` | `(inPtr uint32, inLen uint32) -> uint64` | Applies Cosmos DB partial update operations preserving `>2^53` integers. |
| `eval_sns_filter` | `(inPtr uint32, inLen uint32) -> uint64` | Evaluates or compiles an AWS SNS `FilterPolicy`. |
| `eval_sb_sql_filter` | `(inPtr uint32, inLen uint32) -> uint64` | Evaluates or compiles an Azure Service Bus SQL-92 filter / `CorrelationFilter` / `SqlRuleAction`. |

---

## 3. 1-Crossing 64 KiB Scratch Buffer Protocol (Speedup #3)

Let `scratchPtr = get_scratch_buf()` (cached once per instance after `_initialize()`).

### Request Path (Host -> Wasm)
- **Fast path (`len(req) <= 65536`):**
  1. Write `req` bytes into linear memory at `scratchPtr`.
  2. Call `packed = fn(scratchPtr, req.length)` (or `fn(0, req.length)` — `ptr == 0` is accepted as an alias for `scratchPtr`).
  3. **1 Wasm boundary crossing total** (no `alloc`, no `free` needed).
- **Large payload fallback (`len(req) > 65536`):**
  1. `inPtr = alloc(req.length)`
  2. Write `req` bytes into linear memory at `inPtr`.
  3. `packed = fn(inPtr, req.length)`
  4. `free(inPtr)`

### Response Path (Wasm -> Host)
Every function returns a `uint64` packing `(outPtr, outLen)`:
```
outPtr = uint32(packed >> 32)
outLen = uint32(packed & 0xFFFFFFFF)
```
1. Read `outLen` bytes from linear memory starting at `outPtr`.
2. If `outPtr != scratchPtr && outPtr != 0`, call `free(outPtr)`.
   When `outLen <= 65536`, the kernel writes directly to `scratchPtr`, so `outPtr == scratchPtr` and **no `free(outPtr)` crossing is required**.

---

## 4. Wire Response Prefix & Error Envelope

The first byte of every response payload is a status tag:

- **`0x00` (`StatusOK`)**: Success. Followed immediately by the operation's binary payload bytes.
- **`0x01` (`StatusErr`)**: Failure. Followed immediately by `batchcodec.EncodeValue(errObject)`, where `errObject` is a `KindObject` with fields:
  - `httpStatus` (`KindInt64`): e.g. `400`, `412`, `500`
  - `code` (`KindString`): e.g. `"BadRequest"`, `"ValidationException"`, `"InvalidParameterValue"`, `"PreconditionFailed"`
  - `subStatus` (`KindInt64`): Cosmos/bridge substatus (`0` if unset)
  - `hasSubStatus` (`KindBool`)
  - `errorOrigin` (`KindString`): `"bridge-semantic-strict"` (strict semantic guard / `ST_*` / `udf.*` / `OVER` / subquery / invalid patch path / scan cap) or `"bridge-validation"` (syntax/input validation) or `""`
  - `kind` (`KindString`): e.g. `"invalid_argument"`, `"conditional_check_failed"`, `"internal"`
  - `message` (`KindString`): human-readable diagnostic

---

## 5. `batchcodec` Binary Framing Summary (Speedup #4)

All requests are a single `batchcodec.EncodeValue(KindObject)` (little-endian scalars, LEB128 `uvarint` lengths):

- **`Value` tags:**
  `0x00` Null, `0x01` Bool (`1B`), `0x02` Int64 (`8B LE`), `0x03` Uint64 (`8B LE`), `0x04` Float64 (`8B LE`), `0x05` String (`uvarint + UTF-8`), `0x06` Bytes (`uvarint + bytes`), `0x07` RawJSON (`uvarint + raw UTF-8 JSON` — **never parsed as float64 on host, preserving `>2^53` integers**), `0x08` Array (`uvarint + N*Value`), `0x09` Object (`uvarint + N*(uvarint + key + Value)`).
- **`QB` Batch Frame (`EncodeBatch`):** `['Q','B',0x01,0x00] + uvarint(count) + count*Value`.
- **`QI` Matched Indices Frame (`EncodeMatchedIndices`):** `['Q','I',0x01,0x00] + uint32LE(count) + count*int32LE`.
- **`QC` CompileResult Frame (`EncodeCompileResult`):** `['Q','C',0x01,0x00] + flags(1B) + selectKind(1B) + astKey + referencedFields[] + diagnostics[] + fallbackReason + StructuredQuery + [SupplementalXRange] + [QueryError]`.

---

## 6. Operation Contracts

### 6.1 `compile_query`
- **Request (`KindObject`):**
  - `dialect` (`string`): `"cosmos-sql"` | `"table-odata"` | `"ddb-expr"` | `"ddb-partiql"`
  - `query` (`string`): SQL query, OData `$filter`, DDB `FilterExpression`, or PartiQL statement
  - `params`: Cosmos `KindObject` (`{"@p": val}`) or `KindArray` (`[{"name":"@p","value":val}]`); DDB PartiQL `KindArray` of AttributeValues
  - `names` (`KindObject`): DDB `ExpressionAttributeNames` (`{"#n": "attr"}`)
  - `values` (`KindObject`): DDB `ExpressionAttributeValues` (wire `{"S":...}` or native values)
  - `schemaMode` (`string`): `"BILINGUAL_NATIVE"` (default) or `"STRICT_ENVELOPE"`
  - `maxScanDocs` (`int64`), `containerId` (`string`), `partitionKeyPaths` (`[]string`), `partitionKey` (`string`), `hasPartitionKey` (`bool`), `maxItemCount` (`int64`), `continuation` (`string`)
  - `table` (`string` or `TableSchema` object), `tableSchema` (`KindObject`), `selectFields` (`[]string`), `nextPK` (`string`), `nextRK` (`string`)
  - `indexName` (`string`), `keyCondition` (`string`), `projection` (`string`), `exclusiveStartKey` (`KindObject`), `limit` (`int64`), `scanForward` (`bool`), `select` (`string`)
- **Success Response:** `0x00` + `QC` (`EncodeCompileResult`).

### 6.2 `eval_residual_batch`
- **Request (`KindObject`):**
  - `dialect` (`string`): `"cosmos-sql"` | `"table-odata"` | `"ddb-expr"` | `"ddb-partiql"`
  - `query`, `params`, `names`, `values`, `schemaMode`, `selectFields`, `maxItemCount`, `continuation`
  - `wireItems` (`bool`): for DDB, `true` when `docs` contain wire AttributeValue maps (`{"pk":{"S":"..."}}`), `false` for bilingual-native GCP documents
  - `docs`: `KindArray` of `KindObject`/`KindRawJSON`, **or** `KindBytes` containing a nested `QB` frame
- **Success Response:**
  - `0x00` + `QI` (`EncodeMatchedIndices`) when index-only (`cosmos-sql` / `table-odata` with `HasIndices && nextCont == ""`, or any `ddb-expr` / `ddb-partiql` filter)
  - `0x00` + `QB` (`EncodeBatch`) for projected / scalar / aggregate / continuation items (preserving `>2^53` integers as `KindInt64`/`KindUint64`/`KindRawJSON`).

### 6.3 `eval_cosmos_patch`
- **Request (`KindObject`):** `{doc: <KindObject|KindRawJSON>, condition?: string, operations: [{op, path, from?, value?}]}`
- **Success Response:** `0x00` + `batchcodec.EncodeValue(patchedDoc)` (preserving `>2^53` integers).

### 6.4 `eval_sns_filter`
- **Request (`KindObject`):**
  - `op` (`string`): `"match"` | `"batch"` | `"compile"`
  - `policy` (`string` | `KindRawJSON` | `KindObject`), `scope` (`"MessageAttributes"` | `"MessageBody"`)
  - `"match"`: `body`, `attributes` -> `0x00` + `EncodeValue(KindBool)`
  - `"batch"`: `docs` (`KindArray` or `QB` `KindBytes`) -> `0x00` + `QI` (`EncodeMatchedIndices`)
  - `"compile"`: -> `0x00` + `EncodeValue({compiled: string, ok: bool})`

### 6.5 `eval_sb_sql_filter`
- **Request (`KindObject`):**
  - `op` (`string`): `"match"` | `"batch"` | `"action"` | `"compile"`
  - `expr` (`string`), `action` (`string`), `rule` (`KindObject`), `correlationFilter` (`KindObject`)
  - `"match"`: `message` -> `0x00` + `EncodeValue(KindBool)`
  - `"batch"`: `messages` (`KindArray` or `QB` `KindBytes`) -> `0x00` + `QI` (`EncodeMatchedIndices`)
  - `"action"`: `message` -> `0x00` + `EncodeValue(updatedMessage)`
  - `"compile"`: -> `0x00` + `EncodeValue({compiled: string, ok: bool})`
