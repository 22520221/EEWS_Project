
import re

from obspy.clients.fdsn.header import (
    FDSNException,
    FDSNNoDataException,
    FDSNTimeoutException,
    FDSNTooManyRequestsException,
    FDSNInternalServerException,
    FDSNBadGatewayException,
    FDSNServiceUnavailableException,
)


RETRYABLE_EXCEPTIONS = (
    FDSNTimeoutException,
    FDSNTooManyRequestsException,
    FDSNInternalServerException,
    FDSNBadGatewayException,
    FDSNServiceUnavailableException,
    TimeoutError,
    ConnectionError,
)


RETRYABLE_HTTP_CODES = {
    429,
    500,
    502,
    503,
    504,
}


def classify_fdsn_error(exc):
    """
    Classify an exception into:
        NO_DATA
        RETRYABLE
        NON_RETRYABLE
    """

    if isinstance(exc, FDSNNoDataException):
        return "NO_DATA"

    if isinstance(exc, RETRYABLE_EXCEPTIONS):
        return "RETRYABLE"

    # ObsPy uses the base FDSNException for
    # HTTP codes without a dedicated exception.
    if type(exc) is FDSNException:
        match = re.match(
            r"^Unknown HTTP code:\s*(\d{3})\b",
            str(exc),
        )

        if match:
            code = int(match.group(1))

            if code in RETRYABLE_HTTP_CODES:
                return "RETRYABLE"

    return "NON_RETRYABLE"


def should_retry(exc):
    return classify_fdsn_error(exc) == "RETRYABLE"


def calculate_retry_delay(
    attempt,
    base_delay,
    exc,
):
    if attempt < 1:
        raise ValueError("Attempt must be >= 1")

    if base_delay < 0:
        raise ValueError("Base delay must be >= 0")

    delay = base_delay * (2 ** (attempt - 1))

    # Rate limiting requires a longer delay.
    if isinstance(exc, FDSNTooManyRequestsException):
        delay = max(delay, 30)

    return delay
