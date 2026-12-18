"""Crukx durable-workflow errors.

Mirrors the TypeScript SDK's error taxonomy so Python and Node programs
share the same retryable-vs-fatal contract.
"""

from __future__ import annotations

from typing import Any


class CrukxError(Exception):
    """Base Crukx error with a stable code."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message

    def __str__(self) -> str:  # pragma: no cover - trivial
        return f"{self.code}: {self.message}"


class NonSerializableError(CrukxError):
    """A value that cannot be stored as plain JSON."""

    def __init__(self, path: str, reason: str) -> None:
        super().__init__(
            "NON_SERIALIZABLE",
            f"{path}: {reason}. Step inputs and outputs must be plain JSON.",
        )
        self.path = path
        self.reason = reason


class IntegrityError(CrukxError):
    """Stored output does not match its hash."""

    def __init__(self, step: str) -> None:
        super().__init__(
            "INTEGRITY",
            f'stored output of step "{step}" failed its integrity check',
        )
        self.step = step


class RunInProgressError(CrukxError):
    """Another live execution holds this run."""

    def __init__(self, run_id: str, owner: str) -> None:
        super().__init__("RUN_IN_PROGRESS", f'run "{run_id}" is being executed by {owner}')
        self.run_id = run_id
        self.owner = owner


class LeaseLostError(CrukxError):
    """This execution lost its lease; it may not record results."""

    def __init__(self, run_id: str) -> None:
        super().__init__(
            "LEASE_LOST", f'lost the lease on run "{run_id}"; results were not recorded'
        )
        self.run_id = run_id


class DuplicateStepError(CrukxError):
    """A step name was used twice in one execution."""

    def __init__(self, step: str) -> None:
        super().__init__(
            "DUPLICATE_STEP",
            f'step "{step}" was called twice in one execution; step names must be unique',
        )
        self.step = step


class SideEffectUncertainError(CrukxError):
    """A side-effecting step was interrupted mid-effect."""

    def __init__(self, step: str) -> None:
        super().__init__(
            "SIDE_EFFECT_UNCERTAIN",
            f'side-effecting step "{step}" was interrupted; whether its effect happened is unknown',
        )
        self.step = step


class IdempotencyConflictError(CrukxError):
    """An idempotency key was reused with a different input."""

    def __init__(self, step: str, key: str) -> None:
        super().__init__(
            "IDEMPOTENCY_CONFLICT",
            f'step "{step}": idempotency key "{key}" was already used with a different input',
        )
        self.step = step
        self.key = key


class IdempotencyKeyInUseError(CrukxError):
    """Another live execution holds this idempotency key."""

    def __init__(self, step: str, key: str, run_id: str) -> None:
        super().__init__(
            "IDEMPOTENCY_KEY_IN_USE",
            f'step "{step}": idempotency key "{key}" is held by a live execution of run "{run_id}"',
        )
        self.step = step
        self.key = key
        self.run_id = run_id


class InvalidArgumentError(CrukxError):
    """Invalid argument to a workflow/step option."""

    def __init__(self, message: str) -> None:
        super().__init__("INVALID_ARGUMENT", message)


class FatalStepError(CrukxError):
    """The step failed for a reason that will not change on retry (poison pill).

    The step is recorded as fatally failed and resume will NOT re-execute it.
    """

    def __init__(self, step: str, cause: Any) -> None:
        cause_message = (
            str(cause)
            if not isinstance(cause, Exception)
            else cause.args[0]
            if cause.args
            else str(cause)
        )
        super().__init__(
            "FATAL_STEP",
            f'step "{step}" failed fatally: {cause_message}',
        )
        self.step = step
        self.cause = cause

    @classmethod
    def recorded(cls, step: str, error: str) -> FatalStepError:
        """The error re-raised on resume, rebuilt from the recorded message."""
        prefix = f'step "{step}" failed fatally: '
        reason = error.removeprefix("FatalStepError: ").removeprefix("FATAL_STEP: ")
        return cls(step, reason.removeprefix(prefix))


class StepTimeoutError(CrukxError):
    """A step did not complete within its per-step timeout."""

    def __init__(self, step: str, timeout_ms: float) -> None:
        super().__init__(
            "STEP_TIMEOUT",
            f'step "{step}" did not complete within {timeout_ms} ms',
        )
        self.step = step
        self.timeout_ms = timeout_ms
