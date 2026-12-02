import { BridgeKernelError, evalSbSqlFilter } from "@cloud-migration-bridges/core";
import { InvalidArgumentError } from "./errors.js";

export interface CorrelationFilter {
  readonly correlationId?: string;
  readonly messageId?: string;
  readonly to?: string;
  readonly replyTo?: string;
  readonly subject?: string;
  readonly label?: string;
  readonly sessionId?: string;
  readonly replyToSessionId?: string;
  readonly contentType?: string;
  readonly properties?: Readonly<Record<string, unknown>>;
}

export interface ServiceBusRule {
  readonly name?: string;
  readonly filterType?: "SqlFilter" | "CorrelationFilter" | "TrueFilter" | "FalseFilter" | string;
  readonly sqlExpression?: string;
  readonly sqlFilter?: string;
  readonly action?: string;
  readonly correlationFilter?: CorrelationFilter;
}

export interface ServiceBusFilterMessage {
  readonly messageId?: string;
  readonly contentType?: string;
  readonly subject?: string;
  readonly label?: string;
  readonly correlationId?: string;
  readonly sessionId?: string;
  readonly replyTo?: string;
  readonly replyToSessionId?: string;
  readonly to?: string;
  readonly partitionKey?: string;
  readonly body?: Buffer | Uint8Array | string;
  readonly sequenceNumber?: number;
  readonly deliveryCount?: number;
  readonly orderingKey?: string;
  readonly properties?: Readonly<Record<string, unknown>>;
  readonly applicationProperties?: Readonly<Record<string, unknown>>;
  readonly appProperties?: Readonly<Record<string, unknown>>;
  readonly attributes?: Readonly<Record<string, string>>;
}

function toWireMessage(msg: ServiceBusFilterMessage): Record<string, unknown> {
  return msg as unknown as Record<string, unknown>;
}

function toWireRule(rule: ServiceBusRule): Record<string, unknown> {
  return rule as unknown as Record<string, unknown>;
}

function mapSbKernelError(err: unknown): Error {
  if (err instanceof BridgeKernelError) {
    return new InvalidArgumentError(err.message, err);
  }
  return err instanceof Error ? err : new InvalidArgumentError(String(err), err);
}

export function matchesSqlFilter(expr: string, message: ServiceBusFilterMessage): boolean {
  try {
    return evalSbSqlFilter({
      op: "match",
      expr,
      message: toWireMessage(message),
    });
  } catch (err) {
    throw mapSbKernelError(err);
  }
}

export function matchesCorrelationFilter(
  correlationFilter: CorrelationFilter,
  message: ServiceBusFilterMessage,
): boolean {
  try {
    return evalSbSqlFilter({
      op: "match",
      filterType: "CorrelationFilter",
      correlationFilter: correlationFilter as unknown as Record<string, unknown>,
      message: toWireMessage(message),
    });
  } catch (err) {
    throw mapSbKernelError(err);
  }
}

export function matchesRule(rule: ServiceBusRule, message: ServiceBusFilterMessage): boolean {
  try {
    return evalSbSqlFilter({
      op: "match",
      rule: toWireRule(rule),
      message: toWireMessage(message),
    });
  } catch (err) {
    throw mapSbKernelError(err);
  }
}

export function evalSqlFilterBatch(
  exprOrRule: string | ServiceBusRule,
  messages: readonly ServiceBusFilterMessage[],
): number[] {
  try {
    if (typeof exprOrRule === "string") {
      return evalSbSqlFilter({
        op: "batch",
        expr: exprOrRule,
        messages: messages.map(toWireMessage),
      });
    }
    return evalSbSqlFilter({
      op: "batch",
      rule: toWireRule(exprOrRule),
      messages: messages.map(toWireMessage),
    });
  } catch (err) {
    throw mapSbKernelError(err);
  }
}

export function applySqlRuleAction(
  action: string,
  message: ServiceBusFilterMessage,
): Record<string, unknown> {
  try {
    return evalSbSqlFilter({
      op: "action",
      action,
      message: toWireMessage(message),
    });
  } catch (err) {
    throw mapSbKernelError(err);
  }
}

export function compileSqlFilterToPubSub(expr: string): string {
  try {
    const res = evalSbSqlFilter({
      op: "compile",
      expr,
    });
    return res.ok ? res.compiled : "";
  } catch (err) {
    throw mapSbKernelError(err);
  }
}

export function compileCorrelationFilterToPubSub(correlationFilter: CorrelationFilter): string {
  try {
    const res = evalSbSqlFilter({
      op: "compile",
      filterType: "CorrelationFilter",
      correlationFilter: correlationFilter as unknown as Record<string, unknown>,
    });
    return res.ok ? res.compiled : "";
  } catch (err) {
    throw mapSbKernelError(err);
  }
}

export function compileRuleToPubSub(rule: ServiceBusRule): string {
  try {
    const res = evalSbSqlFilter({
      op: "compile",
      rule: toWireRule(rule),
    });
    return res.ok ? res.compiled : "";
  } catch (err) {
    throw mapSbKernelError(err);
  }
}
