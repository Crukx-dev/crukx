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
 * `sideEffect: "execute-again"` or a new runId.
 */
export class SideEffectUncertainError extends CrukxError {
  constructor(step: string) {
    super(
      "SIDE_EFFECT_UNCERTAIN",
      `side-effecting step "${step}" was interrupted; whether its effect happened is unknown`,
    );
  }
}

export class InvalidArgumentError extends CrukxError {
  constructor(message: string) {
    super("INVALID_ARGUMENT", message);
  }
}
