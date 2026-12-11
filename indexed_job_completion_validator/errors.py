"""Domain errors for the Indexed Job completion validator."""


class IndexedJobValidatorError(Exception):
    """Base class for all validator errors."""


class InvalidJobSpecError(IndexedJobValidatorError):
    """A Job specification violates the Indexed completion contract."""


class MemoryLimitError(IndexedJobValidatorError):
    """A bounded state surface exceeded its item or byte budget."""


class FenceViolation(IndexedJobValidatorError):
    """A result, write, or cancellation used a stale execution generation."""


class LeaseConflict(FenceViolation):
    """A second execution attempted to own an index with a live lease."""


class TerminalJobError(IndexedJobValidatorError):
    """An operation attempted to mutate a terminal Job."""


class EffectKeyConflict(IndexedJobValidatorError):
    """The same idempotency key was used for different effect payloads."""


class UnknownEntityError(IndexedJobValidatorError):
    """A referenced Job, Pod, index, or finalizer does not exist."""
