export class DurableEngineError extends Error {
  constructor(
    message: string,
    readonly code: string,
    readonly statusCode: number
  ) {
    super(message);
    this.name = "DurableEngineError";
  }
}

export class NotFoundError extends DurableEngineError {
  constructor(message: string) {
    super(message, "NOT_FOUND", 404);
  }
}

export class ConflictError extends DurableEngineError {
  constructor(message: string) {
    super(message, "CONFLICT", 409);
  }
}

export class ValidationError extends DurableEngineError {
  constructor(message: string) {
    super(message, "VALIDATION_ERROR", 400);
  }
}

/**
 * Used by the adversarial test harness to model abrupt process death. The engine
 * deliberately leaves the leased step RUNNING instead of recording a failure.
 */
export class SimulatedWorkerCrash extends Error {
  constructor(readonly boundary: string) {
    super(`Simulated worker crash at ${boundary}`);
    this.name = "SimulatedWorkerCrash";
  }
}
