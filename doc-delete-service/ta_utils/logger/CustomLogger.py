import logging


class CustomLogger:
    """Expose the logging methods supplied by the shared production library."""

    def __init__(self, name: str, common_message: str = "") -> None:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
        self.logger = logging.getLogger(name)
        self.common_message = common_message
        self.generic_message: str | None = None

    def set_generic_message(self, message: str | None) -> None:
        """Set or clear the tsp_id context included by the production logger."""

        self.generic_message = message

    def _with_common_message(self, message: str) -> str:
        """Add the context owned by this logger instance to one message."""

        return f"{self.common_message}{message}"

    def debug(self, message: str) -> None:
        self.logger.debug(self._with_common_message(message))

    def info(self, message: str) -> None:
        self.logger.info(self._with_common_message(message))

    def warning(self, message: str) -> None:
        self.logger.warning(self._with_common_message(message))

    def error(self, message: str) -> None:
        self.logger.error(self._with_common_message(message))

