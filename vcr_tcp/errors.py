class CassetteNotFoundError(FileNotFoundError):
    """Raised in 'none' mode when the cassette file does not exist."""


class UnexpectedSendError(AssertionError):
    """Raised during replay when sent bytes don't match the recorded frame."""


class CassetteExhaustedError(EOFError):
    """Raised during replay when more frames are requested than were recorded."""
