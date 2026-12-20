import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { inspect } from "node:util";
import { describe, expect, it } from "vitest";
import {
  AuditDecision,
  AuthMode,
  BridgeClient,
  GCPIdentityType,
  OperationCategory,
  SchemaMode,
  buildAuditHeaders,
  buildAuditRecord,
  computeKeyHash,
  createAuditActor,
  extractPubSubActorSubject,
  extractTraceContext,
  formatAzureDiagnosticId,
  formatAzureLegacyRequestId,
  formatBridgeHeader,
  formatCloudTraceContext,
  formatRequestReason,
  formatSpannerRequestTag,
  formatW3CTraceparent,
  formatWorkforcePrincipal,
  formatWorkloadPrincipal,
  formatXRayTraceId,
  gcsCustomAuditHeaders,
  getCurrentAuditActor,
  injectPubSubAuditAttributes,
  isBridgeMetadataKey,
  normalizeTraceId,
  parseAuditProfile,
  parseAzureDiagnosticId,
  parseCloudTraceContext,
  parseSchemaMode,
  parseStage2SdkConfig,
  parseW3CTraceparent,
  parseXRayTraceId,
  pubsubAuditAttributes,
  sanitizeHeaderValue,
  sanitizeKVValue,
  schemaModeFromEnv,
  serializeAuditRecord,
  shouldEmitAuditRecord,
  stripBridgeMetadata,
} from "../src/index.js";
import { trimGoSpace } from "../src/whitespace.js";

interface Stage2Golden {
  schemaVersion: string;
  schemaMode: {
    parse: Array<{ name: string; input: string; expected: string; expectError: boolean }>;
    envPrecedence: Array<{
      name: string;
      env: Record<string, string>;
      expected: string;
      expectError: boolean;
    }>;
    metadataKeys: Array<{ key: string; isBridgeMetadata: boolean }>;
    formatBridgeHeader: Array<{ input: string; expected: string }>;
  };
  sanitization: {
    headerValue: Array<{ name: string; input: string; maxLen: number; expected: string }>;
    kvValue: Array<{ name: string; input: string; maxLen: number; expected: string }>;
  };
  requestReason: Array<{
    name: string;
    actor: string;
    srcOp: string;
    traceId: string;
    maxLen: number;
    expected: string;
  }>;
  gcsCustomAuditHeaders: Array<{
    name: string;
    input: { actor: string; oid: string; srcOp: string; tenant: string };
    expected: Record<string, string>;
  }>;
  spannerRequestTag: Array<{
    name: string;
    input: {
      actor: string;
      operation: string;
      traceId: string;
      table: string;
      collection: string;
    };
    maxLen: number;
    expected: string;
  }>;
  pubsubAuditAttributes: {
    build: Array<{ name: string; actor: string; expected: Record<string, string> }>;
    extract: Array<{ name: string; attributes: Record<string, string>; expected: string }>;
  };
  principals: {
    workforce: Array<{ name: string; poolId: string; subject: string; expected: string }>;
    workload: Array<{ name: string; poolId: string; subject: string; expected: string }>;
  };
  traceNormalization: {
    roundTrip: Array<{
      name: string;
      traceId: string;
      spanId: string;
      flags: number;
      w3cTraceparent: string;
      awsXRay: string;
      azureDiagnosticId: string;
      azureLegacyRequestId: string;
      gcpCloudTraceContext: string;
    }>;
    parseEdgeCases: Array<{
      name: string;
      format: "w3c" | "xray" | "azure" | "gcp";
      input: string;
      expected: { traceId: string; spanId: string; flags: number };
    }>;
    invalid: Array<{
      format: "w3c" | "xray" | "azure" | "gcp";
      input: string;
      reason: string;
    }>;
    extractPrecedence: Array<{
      name: string;
      headers: Record<string, string>;
      expectedTraceId: string;
    }>;
  };
  keyHash: Array<{ name: string; salt: string; rawKey: string; expected: string }>;
  auditProfileMatrix: Array<{
    profile: string;
    decision: AuditDecision;
    category: OperationCategory;
    forceEmit: boolean;
    dataReadSampleRate: number;
    expectedEmit: boolean;
  }>;
  auditRecordV1: {
    salt: string;
    timestamp: string;
    allowInputRawKey: string;
    allowRedactedExpected: Record<string, unknown>;
    denyExpected: Record<string, unknown>;
  };
}

function loadGolden(): Stage2Golden {
  const envPath = process.env["STAGE2_CORE_GOLDEN_PATH"];
  if (envPath) {
    if (!existsSync(envPath)) {
      throw new Error(`STAGE2_CORE_GOLDEN_PATH does not exist: ${envPath}`);
    }
    return JSON.parse(readFileSync(envPath, "utf8")) as Stage2Golden;
  }

  let dir = path.dirname(fileURLToPath(import.meta.url));
  const searched: string[] = [];
  for (let i = 0; i < 10; i++) {
    const candidate = path.join(dir, "conformance", "vectors", "stage2-core.golden.json");
    searched.push(candidate);
    if (existsSync(candidate)) {
      return JSON.parse(readFileSync(candidate, "utf8")) as Stage2Golden;
    }
    const parent = path.dirname(dir);
    if (parent === dir) break;
    dir = parent;
  }
  throw new Error(`stage2-core.golden.json not found; searched: ${searched.join(", ")}`);
}

const GOLDEN = loadGolden();

describe("Golden Vector Conformance", () => {
  it("matches schemaMode vectors", () => {
    expect(GOLDEN.schemaVersion).toBe("stage2-core.vectors.v1");

    for (const tc of GOLDEN.schemaMode.parse) {
      if (tc.expectError) {
        expect(() => parseSchemaMode(tc.input), tc.name).toThrow();
      } else {
        expect(parseSchemaMode(tc.input), tc.name).toBe(tc.expected);
      }
    }

    for (const tc of GOLDEN.schemaMode.envPrecedence) {
      if (tc.expectError) {
        expect(() => schemaModeFromEnv(tc.env), tc.name).toThrow();
      } else {
        expect(schemaModeFromEnv(tc.env), tc.name).toBe(tc.expected);
      }
    }

    for (const tc of GOLDEN.schemaMode.metadataKeys) {
      expect(isBridgeMetadataKey(tc.key), tc.key).toBe(tc.isBridgeMetadata);
    }

    for (const tc of GOLDEN.schemaMode.formatBridgeHeader) {
      expect(formatBridgeHeader(tc.input)).toBe(tc.expected);
    }

    const orig = {
      _bridge_meta: "1",
      _bridge_types: "2",
      "X-Bridge-Actor-Token": "tok",
      pk: "ORD#1",
    };
    const stripped = stripBridgeMetadata(orig);
    expect(stripped).toEqual({ pk: "ORD#1" });
    expect(Object.keys(orig)).toHaveLength(4);
  });

  it("matches sanitization vectors", () => {
    for (const tc of GOLDEN.sanitization.headerValue) {
      expect(sanitizeHeaderValue(tc.input, tc.maxLen), tc.name).toBe(tc.expected);
    }
    for (const tc of GOLDEN.sanitization.kvValue) {
      expect(sanitizeKVValue(tc.input, tc.maxLen), tc.name).toBe(tc.expected);
    }
  });

  it("matches requestReason vectors", () => {
    for (const tc of GOLDEN.requestReason) {
      expect(formatRequestReason(tc.actor, tc.srcOp, tc.traceId, tc.maxLen), tc.name).toBe(
        tc.expected,
      );
    }
  });

  it("matches gcsCustomAuditHeaders vectors", () => {
    for (const tc of GOLDEN.gcsCustomAuditHeaders) {
      const got = gcsCustomAuditHeaders(tc.input);
      expect(Object.keys(got).length).toBeLessThanOrEqual(4);
      expect(got, tc.name).toEqual(tc.expected);
    }
  });

  it("matches spannerRequestTag vectors", () => {
    for (const tc of GOLDEN.spannerRequestTag) {
      expect(formatSpannerRequestTag(tc.input, tc.maxLen), tc.name).toBe(tc.expected);
    }
  });

  it("matches pubsubAuditAttributes vectors", () => {
    for (const tc of GOLDEN.pubsubAuditAttributes.build) {
      expect(pubsubAuditAttributes(tc.actor), tc.name).toEqual(tc.expected);
    }
    for (const tc of GOLDEN.pubsubAuditAttributes.extract) {
      expect(extractPubSubActorSubject(tc.attributes), tc.name).toBe(tc.expected);
    }
    const base = { existing: "v1" };
    const injected = injectPubSubAuditAttributes(base, "alice@corp.com");
    expect(base).toEqual({ existing: "v1" });
    expect(injected).toEqual({
      existing: "v1",
      "ce-actorsubject": "alice@corp.com",
      "x-bridge-audit-actor": "alice@corp.com",
    });
  });

  it("matches principals vectors", () => {
    for (const tc of GOLDEN.principals.workforce) {
      expect(formatWorkforcePrincipal(tc.poolId, tc.subject), tc.name).toBe(tc.expected);
    }
    for (const tc of GOLDEN.principals.workload) {
      expect(formatWorkloadPrincipal(tc.poolId, tc.subject), tc.name).toBe(tc.expected);
    }
  });

  it("matches traceNormalization vectors including max uint64 Cloud Trace span", () => {
    for (const tc of GOLDEN.traceNormalization.roundTrip) {
      const expected = { traceId: tc.traceId, spanId: tc.spanId, traceFlags: tc.flags };

      const w3c = parseW3CTraceparent(tc.w3cTraceparent);
      expect(w3c, tc.name).toEqual(expected);
      expect(formatW3CTraceparent(w3c)).toBe(tc.w3cTraceparent);
      expect(formatXRayTraceId(w3c)).toBe(tc.awsXRay);
      expect(formatAzureDiagnosticId(w3c)).toBe(tc.azureDiagnosticId);
      expect(formatAzureLegacyRequestId(w3c)).toBe(tc.azureLegacyRequestId);
      expect(formatCloudTraceContext(w3c)).toBe(tc.gcpCloudTraceContext);

      expect(parseXRayTraceId(tc.awsXRay)).toEqual(expected);
      expect(parseAzureDiagnosticId(tc.azureDiagnosticId)).toEqual(expected);
      expect(parseAzureDiagnosticId(tc.azureLegacyRequestId)).toEqual({
        traceId: tc.traceId,
        spanId: tc.spanId,
        traceFlags: 1,
      });
      expect(parseCloudTraceContext(tc.gcpCloudTraceContext)).toEqual(expected);
    }

    const parsers = {
      w3c: parseW3CTraceparent,
      xray: parseXRayTraceId,
      azure: parseAzureDiagnosticId,
      gcp: parseCloudTraceContext,
    } as const;

    for (const tc of GOLDEN.traceNormalization.parseEdgeCases) {
      expect(parsers[tc.format](tc.input), tc.name).toEqual({
        traceId: tc.expected.traceId,
        spanId: tc.expected.spanId,
        traceFlags: tc.expected.flags,
      });
    }

    for (const tc of GOLDEN.traceNormalization.invalid) {
      expect(() => parsers[tc.format](tc.input), `${tc.format}:${tc.reason}`).toThrow();
    }

    for (const tc of GOLDEN.traceNormalization.extractPrecedence) {
      const got = extractTraceContext(tc.headers);
      expect(got?.traceId, tc.name).toBe(tc.expectedTraceId);
    }
  });

  it("matches keyHash vectors and fails closed on empty salt", () => {
    for (const tc of GOLDEN.keyHash) {
      expect(computeKeyHash(tc.rawKey, tc.salt), tc.name).toBe(tc.expected);
    }
    expect(() => computeKeyHash("ssn:123-45-6789", "")).toThrow();
    expect(() => computeKeyHash("ssn:123-45-6789", new Uint8Array())).toThrow();
  });

  it("matches auditProfileMatrix vectors", () => {
    for (const tc of GOLDEN.auditProfileMatrix) {
      const profile = parseAuditProfile(tc.profile);
      const got = shouldEmitAuditRecord({
        profile,
        decision: tc.decision,
        category: tc.category,
        forceEmit: tc.forceEmit,
        dataReadSampleRate: tc.dataReadSampleRate,
      });
      expect(got).toBe(tc.expectedEmit);
    }
  });

  it("matches auditRecordV1 vectors", () => {
    const v1 = GOLDEN.auditRecordV1;
    const allowRec = buildAuditRecord(
      {
        decision: AuditDecision.ALLOW,
        category: OperationCategory.DATA_WRITE,
        authMode: AuthMode.FEDERATED_PRINCIPAL,
        actorVerified: true,
        sourcePrincipal: {
          cloud: "aws",
          arn: "arn:aws:sts::123456789012:assumed-role/ClinicalReader/dr.smith@hospital.org",
          federatedSubject: "dr.smith@hospital.org",
          tenantId: "clinic-west",
        },
        gcpIdentity: {
          type: GCPIdentityType.WORKFORCE_FEDERATION,
          principal:
            "principal://iam.googleapis.com/locations/global/workforcePools/entra-prod/subject/dr.smith@hospital.org",
        },
        sourceOperation: {
          service: "dynamodb",
          action: "PutItem",
          resource: "PatientCharts",
          rawKey: v1.allowInputRawKey,
        },
        gcpTarget: {
          service: "spanner.googleapis.com",
          resource: "projects/my-gcp-prod/instances/hipaa/databases/ehr/tables/PatientCharts",
        },
        traceId: "4bf92f3577b34da6a3ce929d0e0e4736",
        timestamp: v1.timestamp,
      },
      { salt: v1.salt, logRawKeys: false },
    );
    const allowJson = serializeAuditRecord(allowRec);
    expect(allowJson).not.toContain(v1.allowInputRawKey);
    expect(JSON.parse(allowJson)).toEqual(v1.allowRedactedExpected);

    const denyRec = buildAuditRecord(
      {
        decision: AuditDecision.DENY,
        authMode: AuthMode.FEDERATED_PRINCIPAL,
        actorVerified: false,
        sourcePrincipal: { cloud: "aws" },
        sourceOperation: { service: "dynamodb", action: "CreateTable", resource: "orders" },
        reason: "control-plane writes managed by Terraform",
        errorCode: "AccessDenied",
        timestamp: v1.timestamp,
      },
      { salt: v1.salt },
    );
    expect(JSON.parse(serializeAuditRecord(denyRec))).toEqual(v1.denyExpected);
  });
});

describe("BridgeClient, AsyncLocalStorage Isolation & Redaction", () => {
  it("preserves native identity, SchemaMode, nested unwinding, and exception restoration", async () => {
    const native = { id: "spanner-native-1" };
    const client = new BridgeClient(native);
    expect(client.native).toBe(native);
    expect(client.schemaMode).toBe(SchemaMode.BILINGUAL_NATIVE);

    const strict = new BridgeClient(native, { schemaMode: "strict_envelope" });
    expect(strict.schemaMode).toBe(SchemaMode.STRICT_ENVELOPE);
    expect(() => new BridgeClient(native, { schemaMode: "BAD" })).toThrow();

    expect(getCurrentAuditActor()).toBeUndefined();

    // Sync nesting & exception restoration
    client.withAuditActor({ actor: "outer@corp.com" }, () => {
      expect(client.effectiveAuditActor()?.actor).toBe("outer@corp.com");
      expect(() =>
        client.withAuditActor({ actor: "inner@corp.com" }, () => {
          expect(client.effectiveAuditActor()?.actor).toBe("inner@corp.com");
          throw new Error("sync-boom");
        }),
      ).toThrow("sync-boom");
      expect(client.effectiveAuditActor()?.actor).toBe("outer@corp.com");
    });
    expect(getCurrentAuditActor()).toBeUndefined();

    // Async rejection restoration
    await client.withAuditActor({ actor: "async-outer@corp.com" }, async () => {
      await expect(
        client.withAuditActor({ actor: "async-inner@corp.com" }, async () => {
          await new Promise<void>((r) => setImmediate(r));
          expect(client.effectiveAuditActor()?.actor).toBe("async-inner@corp.com");
          throw new Error("async-boom");
        }),
      ).rejects.toThrow("async-boom");
      expect(client.effectiveAuditActor()?.actor).toBe("async-outer@corp.com");
    });
    expect(getCurrentAuditActor()).toBeUndefined();
  });

  it("isolates 24 concurrent async Promise.all branches cleanly", async () => {
    const client = new BridgeClient({ id: "shared-native" });
    await Promise.all(
      Array.from({ length: 24 }, (_, idx) => {
        const actorName = `user-${idx}@corp.com`;
        return client.withAuditActor({ actor: actorName, oidcToken: `tok-${idx}` }, async () => {
          await new Promise<void>((r) => setImmediate(r));
          expect(client.effectiveAuditActor()?.actor).toBe(actorName);
          await new Promise<void>((r) => setTimeout(r, 1));
          const hdrs = client.buildAuditHeaders({ srcOp: "dynamodb.GetItem" });
          expect(hdrs.requestReason).toBe(`actor=${actorName};src=dynamodb.GetItem`);
        });
      }),
    );
    expect(getCurrentAuditActor()).toBeUndefined();
  });

  it("enforces bound vs ambient precedence without mutating base client", () => {
    const native = { id: "gcs-native" };
    const base = new BridgeClient(native);
    const bound = base.forAuditActor({ actor: "bound@corp.com", tenant: "t1" });
    expect(bound.native).toBe(native);
    expect(base.boundAuditActor).toBeUndefined();
    expect(bound.effectiveAuditActor()?.actor).toBe("bound@corp.com");

    bound.withAuditActor({ actor: "ambient@corp.com" }, () => {
      expect(bound.effectiveAuditActor()?.actor).toBe("ambient@corp.com");
    });
    expect(bound.effectiveAuditActor()?.actor).toBe("bound@corp.com");
  });

  it("redacts oidcToken across toString, util.inspect, JSON, and audit headers and has zero runtime deps", () => {
    const secretJwt = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJhbGljZSJ9.SUPER_SECRET_SIG";
    const actor = createAuditActor({
      actor: "alice@corp.com",
      oid: "oid-1",
      oidcToken: secretJwt,
      tenant: "clinic-west",
      srcOp: "dynamodb.PutItem",
      traceId: "4bf92f3577b34da6a3ce929d0e0e4736",
    });

    expect(actor.toString()).not.toContain(secretJwt);
    expect(actor.toString()).toContain("[REDACTED]");
    expect(inspect(actor)).not.toContain(secretJwt);
    expect(JSON.stringify(actor)).not.toContain(secretJwt);

    const hdrs = buildAuditHeaders({ actor });
    expect(hdrs.requestReason).not.toContain(secretJwt);
    expect(hdrs.spannerRequestTag).not.toContain(secretJwt);
    for (const v of Object.values(hdrs.toHTTPHeaders(true))) {
      expect(v).not.toContain(secretJwt);
    }
    for (const v of Object.values(hdrs.toGRPCMetadata(true))) {
      expect(v).not.toContain(secretJwt);
    }
    for (const v of Object.values(hdrs.pubsubAttributes)) {
      expect(v).not.toContain(secretJwt);
    }

    // Verify package.json declares zero runtime dependencies
    const pkgPath = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "package.json");
    const pkg = JSON.parse(readFileSync(pkgPath, "utf8")) as {
      dependencies?: Record<string, string>;
    };
    expect(Object.keys(pkg.dependencies ?? {})).toHaveLength(0);
  });
});

describe("Go unicode.IsSpace Whitespace Parity & Control/BOM Fail-Closed", () => {
  it("matches Go unicode.IsSpace across all 1,114,112 Unicode code points", () => {
    const expected = new Set<number>([
      0x0009, 0x000a, 0x000b, 0x000c, 0x000d, 0x0020, 0x0085, 0x00a0, 0x1680,
      0x2000, 0x2001, 0x2002, 0x2003, 0x2004, 0x2005, 0x2006, 0x2007, 0x2008, 0x2009, 0x200a,
      0x2028, 0x2029, 0x202f, 0x205f, 0x3000,
    ]);
    const trimmed = new Set<number>();
    for (let cp = 0; cp <= 0x10ffff; cp++) {
      if (cp >= 0xd800 && cp <= 0xdfff) continue;
      if (trimGoSpace(String.fromCodePoint(cp)) === "") {
        trimmed.add(cp);
      }
    }
    expect(trimmed).toEqual(expected);
  });

  it("fails closed on BOM and ASCII C0 control characters and trims NEL/Unicode spaces like Go", () => {
    const tid = "deadbeef0123456789abcdef01234567";
    const sid = "0000000000000001";
    const w3cValid = `00-${tid}-${sid}-01`;
    const xrayValid = `Root=1-${tid.slice(0, 8)}-${tid.slice(8)};Parent=${sid};Sampled=1`;
    const azureValid = `|${tid}.${sid}.`;
    const gcpValid = `${tid}/1;o=1`;
    const expectedTc = { traceId: tid, spanId: sid, traceFlags: 1 };

    for (const ch of ["\u0000", "\u0001", "\u001c", "\u001d", "\u001e", "\u001f", "\ufeff"]) {
      expect(() => parseSchemaMode(ch)).toThrow();
      expect(() => parseSchemaMode(`${ch}STRICT_ENVELOPE${ch}`)).toThrow();
      expect(() =>
        schemaModeFromEnv({ SCHEMA_MODE: ch, DATA_MODE: "STRICT_ENVELOPE" }),
      ).toThrow();
      expect(() =>
        schemaModeFromEnv({ SCHEMA_MODE: `${ch}STRICT_ENVELOPE${ch}` }),
      ).toThrow();
      expect(() => parseAuditProfile(ch)).toThrow();
      expect(() => parseAuditProfile(`${ch}minimal${ch}`)).toThrow();
      expect(() => parseW3CTraceparent(`${ch}${w3cValid}${ch}`)).toThrow();
      expect(() => parseXRayTraceId(`${ch}${xrayValid}${ch}`)).toThrow();
      expect(() =>
        parseXRayTraceId(`Root=1-${tid.slice(0, 8)}-${tid.slice(8)};Parent=${sid};Sampled=${ch}1`),
      ).toThrow();
      expect(() => parseAzureDiagnosticId(`${ch}${azureValid}${ch}`)).toThrow();
      expect(() => parseCloudTraceContext(`${ch}${gcpValid}${ch}`)).toThrow();
      expect(() => parseCloudTraceContext(`${tid}${ch}/1;o=1`)).toThrow();
      expect(() => parseCloudTraceContext(`${tid}/${ch}1;o=1`)).toThrow();

      expect(normalizeTraceId(`${ch}${w3cValid}${ch}`)).toBe("");
      expect(normalizeTraceId(`${ch}${tid}${ch}`)).toBe("");
      expect(formatBridgeHeader(`${ch}x-bridge-foo`)).toBe(`x-bridge-${ch}x-bridge-foo`);
      expect(
        extractPubSubActorSubject({
          "ce-actorsubject": ch,
          "x-bridge-audit-actor": "fallback@corp.com",
        }),
      ).toBe(ch);
      expect(formatWorkforcePrincipal(`${ch}my-pool${ch}`, "alice@corp.com")).toBe(
        `principal://iam.googleapis.com/locations/global/workforcePools/${ch}my-pool${ch}/subject/alice@corp.com`,
      );
      expect(
        formatWorkloadPrincipal(
          `${ch}projects/123/locations/global/workloadIdentityPools/p${ch}`,
          "alice@corp.com",
        ),
      ).toBe(
        `principal://iam.googleapis.com/${ch}projects/123/locations/global/workloadIdentityPools/p${ch}/subject/alice@corp.com`,
      );
    }

    for (const sp of [
      "\t",
      "\u000b",
      "\u000c",
      "\u0085",
      "\u00a0",
      "\u1680",
      "\u2003",
      "\u2028",
      "\u2029",
      "\u3000",
    ]) {
      expect(parseSchemaMode(sp)).toBe(SchemaMode.BILINGUAL_NATIVE);
      expect(parseSchemaMode(`${sp}STRICT_ENVELOPE${sp}`)).toBe(SchemaMode.STRICT_ENVELOPE);
      expect(
        schemaModeFromEnv({ SCHEMA_MODE: sp, DATA_MODE: "STRICT_ENVELOPE" }),
      ).toBe(SchemaMode.STRICT_ENVELOPE);
      expect(parseAuditProfile(sp)).toBe("mutations_and_denials");
      expect(parseAuditProfile(`${sp}minimal${sp}`)).toBe("minimal");
      expect(parseW3CTraceparent(`${sp}${w3cValid}${sp}`)).toEqual(expectedTc);
      expect(parseXRayTraceId(`${sp}${xrayValid}${sp}`)).toEqual(expectedTc);
      expect(parseAzureDiagnosticId(`${sp}${azureValid}${sp}`)).toEqual(expectedTc);
      expect(parseCloudTraceContext(`${sp}${gcpValid}${sp}`)).toEqual(expectedTc);
      expect(normalizeTraceId(`${sp}${w3cValid}${sp}`)).toBe(tid);
      expect(normalizeTraceId(`${sp}${tid}${sp}`)).toBe(tid);
      expect(formatBridgeHeader(`${sp}X-Bridge-Foo${sp}`)).toBe("x-bridge-foo");
      expect(
        extractPubSubActorSubject({
          "ce-actorsubject": sp,
          "x-bridge-audit-actor": "fallback@corp.com",
        }),
      ).toBe("fallback@corp.com");
      expect(formatWorkforcePrincipal(`${sp}my-pool${sp}`, "alice@corp.com")).toBe(
        "principal://iam.googleapis.com/locations/global/workforcePools/my-pool/subject/alice@corp.com",
      );
      expect(
        formatWorkloadPrincipal(
          `${sp}projects/123/locations/global/workloadIdentityPools/p${sp}`,
          "alice@corp.com",
        ),
      ).toBe(
        "principal://iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/subject/alice@corp.com",
      );
    }
  });

  it("preserves __proto__ as an own property in stripBridgeMetadata and parseStage2SdkConfig without prototype mutation", () => {
    const rawMeta = JSON.parse(
      '{"__proto__":{"admin":true},"_bridge_meta":"drop","keep":"val"}',
    ) as Record<string, unknown>;
    const stripped = stripBridgeMetadata(rawMeta);
    expect(Object.getPrototypeOf(stripped)).toBe(Object.prototype);
    expect(Object.prototype.hasOwnProperty.call(stripped, "__proto__")).toBe(true);
    expect(stripped["__proto__"]).toEqual({ admin: true });
    expect("admin" in stripped).toBe(false);
    expect(stripped["keep"]).toBe("val");

    const rawCfg = JSON.parse(
      '{"bridge_slug":"aws-dynamodb","labels":{"__proto__":"v1","env":"prod"}}',
    ) as Record<string, unknown>;
    const cfg = parseStage2SdkConfig(rawCfg);
    expect(Object.getPrototypeOf(cfg.labels)).toBe(Object.prototype);
    expect(Object.prototype.hasOwnProperty.call(cfg.labels, "__proto__")).toBe(true);
    expect(cfg.labels["__proto__"]).toBe("v1");
    expect(cfg.labels["env"]).toBe("prod");
  });
});

