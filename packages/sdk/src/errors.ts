export class CrukxError extends Error {
  constructor(
    readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = new.target.name;
  }
}

/** A value that cannot be stored as plain JSON (Date, Map, class instance, NaN, cycle...). */
export class NonSerializableError extends CrukxError {
  constructor(
    readonly path: string,
    reason: string,
  ) {
    super(
      "NON_SERIALIZABLE",
      `${path}: ${reason}. Step inputs and outputs must be plain JSON.`,
    );
  }
}

/** Stored output does not match its hash: the state was modified or corrupted. */
export class IntegrityError extends CrukxError {
  constructor(step: string) {
    super(
      "INTEGRITY",
      `stored output of step "${step}" failed its integrity check`,
    );
  }
}

/** Another live execution holds this run. */
export class RunInProgressError extends CrukxError {
  constructor(runId: string, owner: string) {
    super("RUN_IN_PROGRESS", `run "${runId}" is being executed by ${owner}`);
  }
}

/** This execution lost its lease; it may not record results. */
export class LeaseLostError extends CrukxError {
  constructor(runId: string) {
    super(
      "LEASE_LOST",
      `lost the lease on run "${runId}"; results were not recorded`,
    );
  }
}

export class DuplicateStepError extends CrukxError {
  constructor(step: string) {
    super(
      "DUPLICATE_STEP",
      `step "${step}" was called twice in one execution; step names must be unique`,
    );
  }
}

/**
 * A side-effecting step was interrupted mid-execution, so Crukx cannot tell whether
 * its effect happened. Check the external system, then rerun with
 * `sideEffect: "execute-again"` or a new runId. If the step passes `s.idempotencyKey` to an
 * API that deduplicates by it, declare `externalDedup: true` and it is executed again instead.
 */
export class SideEffectUncertainError extends CrukxError {
  constructor(step: string) {
    super(
      "SIDE_EFFECT_UNCERTAIN",
      `side-effecting step "${step}" was interrupted; whether its effect happened is unknown`,
    );
  }
}

/**
 * The idempotency key was already used with a different step input. One key names one
 * effect: use a new key for a different effect.
 */
export class IdempotencyConflictError extends CrukxError {
  constructor(step: string, key: string) {
    super(
      "IDEMPOTENCY_CONFLICT",
      `step "${step}": idempotency key "${key}" was already used with a different input`,
    );
  }
}

/** Another live execution is running a step with this idempotency key right now. */
export class IdempotencyKeyInUseError extends CrukxError {
  constructor(step: string, key: string, runId: string) {
    super(
      "IDEMPOTENCY_KEY_IN_USE",
      `step "${step}": idempotency key "${key}" is held by a live execution of run "${runId}"`,
    );
  }
}

export class InvalidArgumentError extends CrukxError {
  constructor(message: string) {
    super("INVALID_ARGUMENT", message);
  }
}

/**
 * The step failed for a reason that will not change on retry (a poison pill: bad
 * configuration, missing permanent resource, unrecoverable data). The step is marked
 * fatally failed, and resume will NOT re-execute it: instead the recorded error is
 * re-thrown so the workflow fails fast rather than blindly repeating a doomed step.
 * Wrap the original error: `throw new FatalStepError("charge", cause)`.
 */
export class FatalStepError extends CrukxError {
  readonly step: string;
  readonly reason: unknown;
  constructor(step: string, reason: unknown) {
    const reasonMessage =
      reason instanceof Error ? reason.message : String(reason);
    super("FATAL_STEP", `step "${step}" failed fatally: ${reasonMessage}`);
    this.step = step;
    this.reason = reason;
  }

  /** The error re-thrown on resume, rebuilt from the recorded message. */
  static recorded(step: string, error: string): FatalStepError {
    const prefix = `step "${step}" failed fatally: `;
    const reason = error.replace(/^FatalStepError: /, "");
    return new FatalStepError(
      step,
      reason.startsWith(prefix) ? reason.slice(prefix.length) : reason,
    );
  }
}

/**
 * The step did not complete within its per-step `timeoutMs`. The step is marked
 * failed automatically so resume can proceed past it instead of being blocked
 * forever on a hung step. A timed-out step is re-executable on resume like any
 * other failed step (the timeout applies fresh to each attempt).
 */
export class StepTimeoutError extends CrukxError {
  constructor(
    readonly step: string,
    readonly timeoutMs: number,
  ) {
    super(
      "STEP_TIMEOUT",
      `step "${step}" did not complete within ${timeoutMs} ms`,
    );
  }
}
