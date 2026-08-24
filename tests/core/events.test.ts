import { isWaitForEventCommand, waitForEventCommand } from "@durable-engine/core";
import { describe, expect, it } from "vitest";

describe("external event commands", () => {
  it("creates a branded command with a normalized event name", () => {
    const command = waitForEventCommand("  manager.approved  ");
    expect(isWaitForEventCommand(command)).toBe(true);
    expect(command.eventName).toBe("manager.approved");
    expect(isWaitForEventCommand({ eventName: "manager.approved" })).toBe(false);
  });

  it("rejects empty and oversized event names", () => {
    expect(() => waitForEventCommand("  ")).toThrow(/between 1 and 128/);
    expect(() => waitForEventCommand("x".repeat(129))).toThrow(/between 1 and 128/);
  });
});
