import { inspect } from "node:util";
import {
  type AuditActor,
  BridgeClient,
  type BridgeClientOptions,
  type SchemaMode,
  schemaModeFromEnv,
} from "@gcp-migration-bridges/core";

export interface NativeInvocation {
  readonly method?: string;
  readonly path?: string;
  readonly queryString?: string;
  readonly headers?: Readonly<Record<string, string>>;
  readonly body?: Buffer | Uint8Array | string;
  readonly cloudEvent?: Readonly<Record<string, unknown>>;
  readonly traceContext?: string;
}

export interface HttpShimResponse {
  readonly statusCode: number;
  readonly headers: Record<string, string>;
  readonly body: Buffer;
  readonly cookies?: readonly string[];
  readonly multiValueHeaders?: Readonly<Record<string, readonly string[]>>;
}

export interface ServerlessShimClientOptions<TNative> extends BridgeClientOptions {
  readonly nativeClient: TNative;
  readonly projectId?: string;
  readonly region?: string;
  readonly awsRegion?: string;
  readonly awsAccountId?: string;
  readonly functionName?: string;
  readonly closeHook?: () => void | Promise<void>;
}

export class ServerlessShimClient<TNative = NativeInvocation> extends BridgeClient<TNative> {
  readonly opts: Omit<ServerlessShimClientOptions<TNative>, "boundAuditActor" | "closeHook"> & {
    readonly boundAuditActor?: Readonly<AuditActor>;
  };
  readonly projectId: string;
  readonly region: string;
  readonly awsRegion: string;
  readonly awsAccountId: string;
  readonly functionName: string;
  private readonly ownsClose: boolean;
  private readonly closeHook?: () => void | Promise<void>;
  private closed = false;

  constructor(options: ServerlessShimClientOptions<TNative>) {
    super(options.nativeClient, {
      schemaMode: options.schemaMode ?? schemaModeFromEnv(),
      ...(options.boundAuditActor !== undefined ? { boundAuditActor: options.boundAuditActor } : {}),
    });
    this.projectId = options.projectId ?? "gcp-migration-bridges";
    this.region = options.region ?? "us-central1";
    this.awsRegion = options.awsRegion ?? "us-east-1";
    this.awsAccountId = options.awsAccountId ?? "000000000000";
    this.functionName = options.functionName ?? "serverless-runtime-shims";
    this.ownsClose = (options as { readonly _ownsClose?: boolean })._ownsClose ?? true;
    this.closeHook = options.closeHook;
    // Sanitized opts storing redacted this.boundAuditActor so JSON.stringify / util.inspect never leak oidcToken.
    this.opts = {
      nativeClient: this.native,
      projectId: this.projectId,
      region: this.region,
      awsRegion: this.awsRegion,
      awsAccountId: this.awsAccountId,
      functionName: this.functionName,
      schemaMode: this.schemaMode,
      ...(this.boundAuditActor !== undefined ? { boundAuditActor: this.boundAuditActor } : {}),
    };
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new ServerlessShimClient<TNative>({
      ...this.opts,
      nativeClient: this.native,
      schemaMode: this.schemaMode as SchemaMode,
      boundAuditActor: actor,
      _ownsClose: false,
    } as ServerlessShimClientOptions<TNative>) as this;
  }

  async close(): Promise<void> {
    if (!this.ownsClose || this.closed) {
      return;
    }
    this.closed = true;
    await this.closeHook?.();
  }

  toJSON(): Record<string, unknown> {
    return {
      projectId: this.projectId,
      region: this.region,
      awsRegion: this.awsRegion,
      awsAccountId: this.awsAccountId,
      functionName: this.functionName,
      schemaMode: this.schemaMode,
      boundAuditActor: this.boundAuditActor,
    };
  }

  [Symbol.for("nodejs.util.inspect.custom")](): string {
    return `ServerlessShimClient ${inspect(this.toJSON(), { depth: 4 })}`;
  }
}
