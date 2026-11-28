import { AsyncLocalStorage } from "node:async_hooks";
import { type AuditActor, type AuditActorInput, createAuditActor } from "./audit.js";

const auditActorStorage = new AsyncLocalStorage<Readonly<AuditActor>>();

export function getCurrentAuditActor(): Readonly<AuditActor> | undefined {
  return auditActorStorage.getStore();
}

export function withAuditActor<T>(actor: AuditActorInput, fn: () => T): T {
  const normalized = createAuditActor(actor);
  return auditActorStorage.run(normalized, fn);
}
