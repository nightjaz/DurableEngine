import type { JsonValue, RuntimeJsonSchema } from "@durable-engine/core";

export interface JsonSchema<T extends JsonValue> extends RuntimeJsonSchema {
  parse(value: JsonValue): T;
}

export function jsonSchema<T extends JsonValue>(
  id: string,
  parse: (value: JsonValue) => T
): JsonSchema<T> {
  if (!id.trim()) throw new Error("Schema id cannot be empty");
  return { id, parse };
}

export const stringSchema = (id: string): JsonSchema<string> => jsonSchema(id, (value) => {
  if (typeof value !== "string") throw new Error("expected a string");
  return value;
});

export const numberSchema = (id: string): JsonSchema<number> => jsonSchema(id, (value) => {
  if (typeof value !== "number" || !Number.isFinite(value)) throw new Error("expected a finite number");
  return value;
});

export const booleanSchema = (id: string): JsonSchema<boolean> => jsonSchema(id, (value) => {
  if (typeof value !== "boolean") throw new Error("expected a boolean");
  return value;
});
