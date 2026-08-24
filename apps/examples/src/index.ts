import type { JsonValue } from "@durable-engine/core";
import {
  defineWorkflow,
  dagStep,
  jsonSchema,
  run,
  sleepStep,
  step,
  waitForEvent,
  waitForEventStep,
  workflow,
  type EventEnvelope
} from "@durable-engine/sdk";

function asObject(input: JsonValue): Record<string, JsonValue> {
  if (input === null || Array.isArray(input) || typeof input !== "object") {
    throw new Error("document-pipeline expects a JSON object");
  }
  return input;
}

export const documentPipeline = workflow("document-pipeline", 1, [
  step("extract-document", (input) => {
    const value = asObject(input);
    if (typeof value.document !== "string") throw new Error("document must be a string");
    return { document: value.document, extractedText: value.document.trim() };
  }),
  step(
    "classify-document",
    (input) => {
      const value = asObject(input);
      const text = String(value.extractedText ?? "");
      return { ...value, classification: text.length > 40 ? "long" : "short" };
    },
    {
      maxAttempts: 3,
      initialDelayMs: 2_000,
      multiplier: 2,
      maxDelayMs: 30_000,
      retryableErrorNames: ["Error"]
    }
  ),
  step("generate-report", (input, context) => {
    const value = asObject(input);
    return {
      classification: value.classification ?? null,
      characterCount: String(value.extractedText ?? "").length,
      generatedBy: context.stepName
    };
  })
]);

export const paymentDemo = workflow("payment-demo", 1, [
  step("charge-payment", async (input, context) => {
    const value = asObject(input);
    if (typeof value.customerId !== "string" || !value.customerId) {
      throw new Error("customerId must be a non-empty string");
    }
    if (typeof value.amount !== "number" || value.amount <= 0) {
      throw new Error("amount must be a positive number");
    }
    const currency = typeof value.currency === "string" ? value.currency : "USD";
    const charge = await context.recordEffect("payment-charge", {
      customerId: value.customerId,
      amount: value.amount,
      currency
    });
    return {
      paymentId: charge.id,
      effectIdempotencyKey: charge.idempotencyKey,
      amount: value.amount,
      currency
    };
  })
]);

export const timerDemo = workflow("timer-demo", 1, [
  step("prepare", (input) => ({ ...asObject(input), prepared: true })),
  sleepStep("follow-up-delay", "1m"),
  step("follow-up", (input) => ({ ...asObject(input), followedUp: true }))
]);

export const approvalDemo = workflow("approval-demo", 1, [
  step("prepare-document", (input) => ({ ...asObject(input), approvalStatus: "pending" })),
  waitForEventStep("wait-for-manager", "manager.approved"),
  step("publish-document", (input) => {
    const value = asObject(input);
    const previous = asObject(value.previous ?? null);
    const event = asObject(value.event ?? null);
    const approval = asObject(event.payload ?? null);
    return {
      ...previous,
      approvalStatus: "approved",
      approvedBy: approval.approvedBy ?? "unknown",
      published: true
    };
  })
]);

export const documentDagDemo = workflow("document-dag-demo", 1, [
  dagStep("upload", [], (input) => ({ upload: asObject(input) })),
  dagStep("ocr", ["upload"], () => ({ text: "extracted text" })),
  dagStep("metadata", ["upload"], () => ({ pages: 1, format: "pdf" })),
  dagStep("merge", ["ocr", "metadata"], (input) => ({
    document: asObject(input),
    merged: true
  }))
]);

interface TypedApprovalInput {
  [key: string]: JsonValue;
  document: string;
}

interface PreparedApproval {
  [key: string]: JsonValue;
  document: string;
  approvalStatus: "pending";
}

interface ManagerApproval {
  [key: string]: JsonValue;
  approvedBy: string;
}

interface PublishedApproval {
  [key: string]: JsonValue;
  document: string;
  approvalStatus: "approved";
  approvedBy: string;
  published: true;
}

const typedApprovalInput = jsonSchema<TypedApprovalInput>("typed-approval-input-v1", (input) => {
  const value = asObject(input);
  if (typeof value.document !== "string" || !value.document) {
    throw new Error("document must be a non-empty string");
  }
  return { document: value.document };
});

const typedApprovalOutput = jsonSchema<PublishedApproval>("typed-approval-output-v1", (output) => {
  const value = asObject(output);
  if (
    typeof value.document !== "string" || value.approvalStatus !== "approved" ||
    typeof value.approvedBy !== "string" || value.published !== true
  ) {
    throw new Error("expected a published approval result");
  }
  return {
    document: value.document,
    approvalStatus: "approved",
    approvedBy: value.approvedBy,
    published: true
  };
});

export const typedApprovalDemo = defineWorkflow({
  name: "typed-approval-demo",
  version: 1,
  inputSchema: typedApprovalInput,
  outputSchema: typedApprovalOutput,
  steps: [
    run<TypedApprovalInput, PreparedApproval>("prepare-document", (input) => ({
      document: input.document,
      approvalStatus: "pending"
    }), { revision: "1" }),
    waitForEvent<PreparedApproval, ManagerApproval>("wait-for-manager", "manager.approved"),
    run<EventEnvelope<PreparedApproval, ManagerApproval>, PublishedApproval>(
      "publish-document",
      (input) => ({
        document: input.previous.document,
        approvalStatus: "approved",
        approvedBy: input.event.payload.approvedBy,
        published: true
      }),
      { revision: "1" }
    )
  ]
});

export const exampleWorkflows = [
  documentPipeline,
  paymentDemo,
  timerDemo,
  approvalDemo,
  documentDagDemo,
  typedApprovalDemo
] as const;
