import json
import logging

from utils.logger import get_logger, JsonFormatter


class TestGetLogger:
    def test_returns_logger_instance(self):
        logger = get_logger("test")
        assert isinstance(logger, logging.Logger)

    def test_logger_name(self):
        logger = get_logger("my-service")
        assert logger.name == "my-service"

    def test_logger_default_level(self):
        logger = get_logger("test-level")
        assert logger.level == logging.INFO

    def test_logger_custom_level(self):
        logger = get_logger("test-debug", level="DEBUG")
        assert logger.level == logging.DEBUG

    def test_logger_has_handler(self):
        logger = get_logger("test-handler")
        assert len(logger.handlers) >= 1

    def test_logger_handler_uses_json_formatter(self):
        logger = get_logger("test-formatter")
        handler = logger.handlers[0]
        assert isinstance(handler.formatter, JsonFormatter)

    def test_no_duplicate_handlers(self):
        """Calling get_logger twice should not add duplicate handlers."""
        logger1 = get_logger("test-dup")
        handler_count = len(logger1.handlers)
        logger2 = get_logger("test-dup")
        assert len(logger2.handlers) == handler_count


class TestJsonFormatter:
    def test_format_produces_valid_json(self):
        formatter = JsonFormatter()
        record = logging.LogRecord(
            name="test", level=logging.INFO, pathname="test.py",
            lineno=1, msg="Hello world", args=(), exc_info=None,
        )
        output = formatter.format(record)
        parsed = json.loads(output)
        assert parsed["message"] == "Hello world"
        assert parsed["level"] == "INFO"
        assert parsed["logger"] == "test"
        assert "timestamp" in parsed

    def test_format_includes_exception(self):
        formatter = JsonFormatter()
        try:
            raise ValueError("test error")
        except ValueError:
            import sys
            exc_info = sys.exc_info()

        record = logging.LogRecord(
            name="test", level=logging.ERROR, pathname="test.py",
            lineno=1, msg="Error occurred", args=(), exc_info=exc_info,
        )
        output = formatter.format(record)
        parsed = json.loads(output)
        assert "exception" in parsed
        assert "ValueError" in parsed["exception"]
