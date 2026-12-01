import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import {
  SchemaMode,
  Stage2Envelope,
  loadStage2SdkConfigFromEnv,
  loadStage2SdkConfigFromFile,
  loadStage2SdkConfigFromJson,
  parseStage2SdkConfig,
} from "../src/index.js";

describe("Stage2SdkConfig and Stage2Envelope", () => {
  it("applies defaults and loads config from JSON file and env", () => {
    const def = parseStage2SdkConfig();
    expect(def.bridge_slug).toBe("");
    expect(def.region).toBe("us-central1");
    expect(def.schema_mode).toBe("BILINGUAL_NATIVE");
    expect(def.auth_mode).toBe("FEDERATED_PRINCIPAL");
    expect(def.audit_profile).toBe("mutations_and_denials");
    expect(def.audit_schema_version).toBe("bridge.audit.v1");
    expect(def.immutable_audit_retention_days).toBe(365);

    const dir = mkdtempSync(join(tmpdir(), "core-stage2-ts-"));
    try {
      const cfgPath = join(dir, "stage2.json");
      writeFileSync(
        cfgPath,
        JSON.stringify({
          bridge_slug: "aws-eventbridge",
          project_id: "file-proj",
          region: "us-east1",
          schema_mode: "STRICT_ENVELOPE",
          audit_log_raw_keys: true,
          auto_provision_dev: true,
          immutable_audit_retention_days: 730,
          direct_path_enabled: true,
          gcp_resource_ids: { bus: "default-bus" },
          labels: { env: "staging" },
          extra: { shards: 2 },
        }),
      );
      const fromFile = loadStage2SdkConfigFromFile(cfgPath);
      expect(fromFile.bridge_slug).toBe("aws-eventbridge");
      expect(fromFile.project_id).toBe("file-proj");
      expect(fromFile.region).toBe("us-east1");
      expect(fromFile.schema_mode).toBe("STRICT_ENVELOPE");
      expect(fromFile.audit_log_raw_keys).toBe(true);
      expect(fromFile.auto_provision_dev).toBe(true);
      expect(fromFile.immutable_audit_retention_days).toBe(730);
      expect(fromFile.direct_path_enabled).toBe(true);
      expect(fromFile.gcp_resource_ids["bus"]).toBe("default-bus");
      expect(fromFile.labels["env"]).toBe("staging");
      expect(fromFile.extra["shards"]).toBe(2);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }

    const fromEnv = loadStage2SdkConfigFromEnv({
      BRIDGE_SLUG: "aws-kinesis",
      GCP_PROJECT_ID: "env-proj",
      GCP_REGION: "europe-west1",
      AUDIT_LOG_RAW_KEYS: "yes",
      AUTO_PROVISION_DEV: "1",
      IMMUTABLE_AUDIT_RETENTION_DAYS: "90",
      DIRECT_PATH_ENABLED: "true",
    });
    expect(fromEnv.bridge_slug).toBe("aws-kinesis");
    expect(fromEnv.project_id).toBe("env-proj");
    expect(fromEnv.region).toBe("europe-west1");
    expect(fromEnv.audit_log_raw_keys).toBe(true);
    expect(fromEnv.auto_provision_dev).toBe(true);
    expect(fromEnv.immutable_audit_retention_days).toBe(90);
    expect(fromEnv.direct_path_enabled).toBe(true);

    const fromJsonEnv = loadStage2SdkConfigFromEnv({
      STAGE2_SDK_CONFIG_JSON: JSON.stringify({ bridge_slug: "azure-eventgrid", project_id: "json-env" }),
    });
    expect(fromJsonEnv.bridge_slug).toBe("azure-eventgrid");
    expect(fromJsonEnv.project_id).toBe("json-env");

    expect(() => loadStage2SdkConfigFromJson("[]")).toThrow(TypeError);
  });

  it("exposes .native, config, bound actor, and invoke audit headers", () => {
    const native = { ping: () => "ok" };
    const cfg = parseStage2SdkConfig({
      bridge_slug: "aws-eventbridge",
      project_id: "demo-project",
      schema_mode: "STRICT_ENVELOPE",
      gcp_resource_ids: { primary: "res-1" },
    });
    const envelope = new Stage2Envelope(native, { config: cfg });
    expect(envelope.native).toBe(native);
    expect(envelope.schemaMode).toBe(SchemaMode.STRICT_ENVELOPE);
    expect(envelope.config.gcp_resource_ids["primary"]).toBe("res-1");

    const out = envelope.withAuditActor({ actor: "user:alice@example.com", reason: "unit-test" }, () =>
      envelope.invoke("PutEvents", (n, h) => `${n.ping()}:${h.requestReason}`, "trace-1"),
    );
    expect(out).toContain("ok:actor=user:alice@example.com");

    const bound = envelope.forAuditActor({ actor: "bound@example.com", reason: "bound" });
    expect(bound.native).toBe(native);
    expect(bound.buildAuditHeaders({ srcOp: "Publish" }).requestReason).toContain("actor=bound@example.com");
  });
});
