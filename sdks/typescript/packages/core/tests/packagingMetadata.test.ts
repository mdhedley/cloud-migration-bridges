import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

interface RootPackageJson {
  version: string;
  packageManager?: string;
}

interface WorkspacePackageJson {
  name: string;
  version: string;
  dependencies?: Record<string, string>;
  publishConfig?: {
    access?: string;
  };
}

const THIS_DIR = dirname(fileURLToPath(import.meta.url));
const TS_WORKSPACE_ROOT = resolve(THIS_DIR, "../../..");
const WRAPPER_SLUGS = [
  "aws-dynamodb",
  "aws-s3-advanced",
  "aws-sqs-sns",
  "azure-blob-storage",
  "azure-cosmos-nosql",
  "azure-servicebus-queues",
  "secrets-config-kms",
] as const;

function parseSemver(version: string): readonly [number, number, number] {
  const match = /^(\d+)\.(\d+)\.(\d+)$/.exec(version);
  expect(match, `Expected X.Y.Z semver version, got ${version}`).not.toBeNull();
  return [Number(match?.[1]), Number(match?.[2]), Number(match?.[3])];
}

describe("TypeScript SDK packaging metadata", () => {
  it("pins packageManager to pnpm@9.15.9", () => {
    const rootPkg = JSON.parse(
      readFileSync(resolve(TS_WORKSPACE_ROOT, "package.json"), "utf8"),
    ) as RootPackageJson;
    expect(rootPkg.packageManager).toBe("pnpm@9.15.9");
  });

  it("aligns workspace and all 8 packages at version >= 0.5.2 with public publishConfig", () => {
    const rootPkg = JSON.parse(
      readFileSync(resolve(TS_WORKSPACE_ROOT, "package.json"), "utf8"),
    ) as RootPackageJson;
    const [major, minor, patch] = parseSemver(rootPkg.version);
    expect(major > 0 || minor > 5 || (minor === 5 && patch >= 2)).toBe(true);

    const corePkg = JSON.parse(
      readFileSync(resolve(TS_WORKSPACE_ROOT, "packages/core/package.json"), "utf8"),
    ) as WorkspacePackageJson;
    expect(corePkg.version).toBe(rootPkg.version);
    expect(corePkg.publishConfig?.access).toBe("public");

    for (const slug of WRAPPER_SLUGS) {
      const pkg = JSON.parse(
        readFileSync(resolve(TS_WORKSPACE_ROOT, `packages/${slug}/package.json`), "utf8"),
      ) as WorkspacePackageJson;
      expect(pkg.version).toBe(rootPkg.version);
      expect(pkg.dependencies?.["@cloud-migration-bridges/core"]).toBe("workspace:*");
      expect(pkg.publishConfig?.access).toBe("public");
    }
  });
});
