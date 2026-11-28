import {
  type AuditActor,
  type AuditActorInput,
  type AuditHeaders,
  type BuildAuditHeadersOptions,
  buildAuditHeaders,
  createAuditActor,
} from "./audit.js";
import { getCurrentAuditActor, withAuditActor as runWithAuditActor } from "./context.js";
import { type SchemaMode, parseSchemaMode } from "./schemaMode.js";

export interface BridgeClientOptions {
  readonly schemaMode?: SchemaMode | string | null;
  readonly boundAuditActor?: AuditActorInput;
}

export class BridgeClient<TNative> {
  readonly native: TNative;
  readonly schemaMode: SchemaMode;
  readonly boundAuditActor?: Readonly<AuditActor>;

  constructor(nativeClient: TNative, options: BridgeClientOptions = {}) {
    this.native = nativeClient;
    this.schemaMode = parseSchemaMode(options.schemaMode);
    this.boundAuditActor = options.boundAuditActor
      ? createAuditActor(options.boundAuditActor)
      : undefined;
  }

  effectiveAuditActor(): Readonly<AuditActor> | undefined {
    return getCurrentAuditActor() ?? this.boundAuditActor;
  }

  withAuditActor<T>(actor: AuditActorInput, fn: () => T): T {
    return runWithAuditActor(actor, fn);
  }

  forAuditActor(actor: AuditActorInput): this {
    return this.cloneWithActor(createAuditActor(actor));
  }

  protected cloneWithActor(actor: Readonly<AuditActor>): this {
    return new BridgeClient(this.native, {
      schemaMode: this.schemaMode,
      boundAuditActor: actor,
    }) as this;
  }

  buildAuditHeaders(options: BuildAuditHeadersOptions = {}): AuditHeaders {
    return buildAuditHeaders({
      ...options,
      actor: options.actor ?? this.effectiveAuditActor(),
    });
  }
}
