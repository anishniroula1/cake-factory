import logging


class CustomLogger:
    """Expose the logging interface supplied by the shared production library."""

    def __init__(
        self,
        name: str = "doc2vec_completed.opensearch",
        common_message: str = "",
    ) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )
        self.logger = logging.getLogger(name)
        self.common_message = common_message
        self.generic_message: str | None = None

    def set_generic_message(self, message: str | None) -> None:
        """Set shared request context, such as tsp_id=1040, or clear it with None."""

        self.generic_message = message

    def _with_common_message(self, message: str) -> str:
        """Add this logger instance's document context to one message."""

        return f"{self.common_message}{message}"

    def debug(self, message: str) -> None:
        """Write a debug-level diagnostic message."""

        self.logger.debug(self._with_common_message(message))

    def info(self, message: str) -> None:
        """Write an informational service event."""

        self.logger.info(self._with_common_message(message))

    def warning(self, message: str) -> None:
        """Write a warning for a recoverable problem."""

        self.logger.warning(self._with_common_message(message))

    def error(self, message: str) -> None:
        """Write an error-level service event."""

        self.logger.error(self._with_common_message(message))

