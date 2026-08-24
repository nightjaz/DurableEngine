import { DurableEngine, type ExecutionStore } from "@durable-engine/core";
import { describe, expect, it } from "vitest";

const unusedStore = {} as ExecutionStore;

describe("workflow definition validation", () => {
  it("rejects duplicate stable step names", () => {
    expect(
      () => new DurableEngine(unusedStore, [{
        name: "invalid",
        version: 1,
        steps: [
          { name: "same", run: () => null },
          { name: "same", run: () => null }
        ]
      }])
    ).toThrow("Duplicate step name same");
  });

  it("rejects definitions with no steps", () => {
    expect(
      () => new DurableEngine(unusedStore, [{ name: "empty", version: 1, steps: [] }])
    ).toThrow("has no steps");
  });

  it.each([
    {
      label: "mixed dependency modes",
      steps: [
        { name: "root", dependsOn: [], run: () => null },
        { name: "child", run: () => null }
      ],
      message: "cannot mix explicit DAG dependencies"
    },
    {
      label: "unknown dependencies",
      steps: [{ name: "root", dependsOn: ["missing"], run: () => null }],
      message: "depends on unknown step missing"
    },
    {
      label: "self dependencies",
      steps: [{ name: "root", dependsOn: ["root"], run: () => null }],
      message: "cannot depend on itself"
    },
    {
      label: "duplicate dependencies",
      steps: [
        { name: "root", dependsOn: [], run: () => null },
        { name: "child", dependsOn: ["root", "root"], run: () => null }
      ],
      message: "repeats dependency root"
    },
    {
      label: "cycles",
      steps: [
        { name: "left", dependsOn: ["right"], run: () => null },
        { name: "right", dependsOn: ["left"], run: () => null }
      ],
      message: "contains a dependency cycle"
    }
  ])("rejects $label", ({ steps, message }) => {
    expect(() => new DurableEngine(unusedStore, [{ name: "invalid-dag", version: 1, steps }]))
      .toThrow(message);
  });
});
