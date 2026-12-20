import { readFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import {
  InvalidArgumentError,
  type ServiceBusFilterMessage,
  applySqlRuleAction,
  dotNetGuidBytesToUuid,
  isReservedApplicationProperty,
  matchesSqlFilter,
  uuidToDotNetGuidBytes,
} from "../src/index.js";

interface SqlActionUpdatedMessage {
  subject?: string;
  appProperties?: Record<string, unknown>;
  properties?: { Subject?: string };
}

interface AzureServiceBusGoldenVectors {
  schemaVersion: string;
  bridgeId: string;
  dotnetGuid: {
    roundTrip: Array<{ name: string; uuid: string; expectedHex: string }>;
    invalidBytesHex: Array<{ name: string; hex: string }>;
  };
  sqlFilter: {
    message: ServiceBusFilterMessage;
    cases: Array<{ name: string; expr: string; expected: boolean }>;
  };
  sqlAction: {
    cases: Array<{
      name: string;
      action: string;
      message: ServiceBusFilterMessage;
      expectedAppProperties?: Record<string, unknown>;
      expectedSubject?: string;
      removedKeys?: string[];
      expectError: boolean;
    }>;
  };
  reservedApplicationProperties: Array<{ name: string; key: string; isReserved: boolean }>;
}

function loadVectors(): AzureServiceBusGoldenVectors {
  let cur = dirname(fileURLToPath(import.meta.url));
  for (let i = 0; i < 10; i++) {
    const candidate = join(cur, "conformance", "vectors", "tier-a", "azure-servicebus-queues.golden.json");
    try {
      return JSON.parse(readFileSync(candidate, "utf8")) as AzureServiceBusGoldenVectors;
    } catch {
      cur = resolve(cur, "..");
    }
  }
  throw new Error("azure-servicebus-queues.golden.json not found");
}

describe("azure-servicebus-queues tier-a golden vectors", () => {
  it("matches dotnetGuid, sqlFilter, and sqlAction", () => {
    const vec = loadVectors();
    expect(vec.schemaVersion).toBe("tier-a.vectors.v1");
    expect(vec.bridgeId).toBe("azure-servicebus-queues");

    for (const c of vec.dotnetGuid.roundTrip as Array<{ name: string; uuid: string; expectedHex: string }>) {
      const bytes = uuidToDotNetGuidBytes(c.uuid);
      expect(Buffer.from(bytes).toString("hex"), c.name).toBe(c.expectedHex);
      expect(dotNetGuidBytesToUuid(bytes), c.name).toBe(c.uuid);
    }

    for (const c of vec.dotnetGuid.invalidBytesHex as Array<{ name: string; hex: string }>) {
      expect(() => dotNetGuidBytesToUuid(Buffer.from(c.hex, "hex")), c.name).toThrow();
    }

    const filterMsg = vec.sqlFilter.message as ServiceBusFilterMessage;
    for (const c of vec.sqlFilter.cases as Array<{ name: string; expr: string; expected: boolean }>) {
      expect(matchesSqlFilter(c.expr, filterMsg), c.name).toBe(c.expected);
    }

    for (const c of vec.sqlAction.cases as Array<{
      name: string;
      action: string;
      message: ServiceBusFilterMessage;
      expectedAppProperties?: Record<string, unknown>;
      expectedSubject?: string;
      removedKeys?: string[];
      expectError: boolean;
    }>) {
      if (c.expectError) {
        expect(() => applySqlRuleAction(c.action, c.message), c.name).toThrow(InvalidArgumentError);
        continue;
      }
      const updated = applySqlRuleAction(c.action, c.message) as unknown as SqlActionUpdatedMessage;
      const appProps = updated.appProperties ?? {};
      for (const [k, v] of Object.entries(c.expectedAppProperties ?? {})) {
        expect(appProps[k], `${c.name}:${k}`).toEqual(v);
      }
      for (const rk of c.removedKeys ?? []) {
        expect(rk in appProps, `${c.name}:removed:${rk}`).toBe(false);
      }
      if (c.expectedSubject !== undefined) {
        const subject = updated.subject ?? updated.properties?.Subject;
        expect(subject, c.name).toBe(c.expectedSubject);
      }
    }

    for (const c of vec.reservedApplicationProperties) {
      expect(isReservedApplicationProperty(c.key), c.name).toBe(c.isReserved);
    }
  });
});
