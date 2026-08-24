import {
  waitForEventCommandBrand,
  type WaitForEventCommand
} from "./types.js";

export function waitForEventCommand(eventName: string): WaitForEventCommand {
  const normalized = eventName.trim();
  if (!normalized || normalized.length > 128) {
    throw new Error("eventName must contain between 1 and 128 characters");
  }
  return { [waitForEventCommandBrand]: true, eventName: normalized };
}

export function isWaitForEventCommand(value: unknown): value is WaitForEventCommand {
  return Boolean(
    value &&
    typeof value === "object" &&
    (value as Record<PropertyKey, unknown>)[waitForEventCommandBrand] === true &&
    typeof (value as Record<PropertyKey, unknown>).eventName === "string"
  );
}
