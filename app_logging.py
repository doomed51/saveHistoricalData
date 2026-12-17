"""Shared NDJSON application logging.

This module is the single logging entry point for application code. It
exposes only three logging operations -- :func:`info`, :func:`warn`, and
:func:`error` -- plus one configuration call, :func:`configure`. No debug
operation is provided.

Each call emits one newline-delimited JSON (NDJSON) object through the named
stdlib logger (for example ``maintain_all`` or ``spx_ticks``) to every handler
installed by :func:`configure`. The named stdlib loggers remain ordinary
loggers, so ``unittest.TestCase.assertLogs`` and logger-based filtering keep
working.

Record envelope (reserved top-level keys):

* ``ts`` -- ISO 8601 timestamp with an explicit UTC offset and millisecond
  precision (for example ``2026-12-17T15:04:05.123+00:00``).
* ``level`` -- ``INFO``, ``WARN``, or ``ERROR``.
* ``event`` -- stable dot-namespaced event name supplied by the caller.
* ``message`` -- concise human-readable text supplied by the caller.

Additional ``**fields`` become flat top-level keys; use snake_case names
(for example ``lane``, ``session``, ``duration_ms``, ``error_type``). There
is no nested context object. Context fields cannot override the envelope
keys. ``traceback`` is derived only from a supplied exception. Values that
are not JSON-serializable are rendered safely as strings, and JSON encoding
escapes newlines and control characters so every record stays on one line.

Public API
----------

``configure(log_path, *logger_names) -> str``
    Accept one or more component logger names, either as separate arguments
    or as a single iterable of names. Creates the parent directory of
    ``log_path`` when missing, closes and removes handlers this module
    previously installed (leaving unrelated handlers alone), and installs
    one NDJSON stderr console handler and one
    ``TimedRotatingFileHandler(log_path, when='midnight', backupCount=30,
    encoding='utf-8')`` on each named logger. Returns the log file path.

    Example entry-point calls::

        app_logging.configure('logs/maintain_all.log',
                              'maintain_all', 'spx_ticks')
        app_logging.configure('logs/spx_ticks.log', 'spx_ticks')

``info(logger_name, event, message, **fields)``
    Emit an ``INFO`` record. Use for lifecycle, progress, and summary
    events.

``warn(logger_name, event, message, **fields)``
    Emit a ``WARN`` record. Handled abnormal conditions (for example a
    retry, unavailable data, or a cleanup disconnect failure) are WARN
    records carrying ``error_type`` and ``error`` fields and no traceback::

        app_logging.warn('maintain_all', 'scheduler.retry', 'retrying',
                         lane='tick_latest',
                         error_type=type(exc).__name__, error=str(exc))

``error(logger_name, event, message, exception=None, **fields)``
    Emit an ``ERROR`` record. For the single boundary record that catches
    an unexpected exception, pass the exception object positionally or as
    ``exception=...``. The record receives ``error_type`` (the exception
    class name), ``error`` (the exception message), and ``traceback`` (the
    formatted traceback string), overriding any same-named fields::

        try:
            ...
        except Exception as exc:
            app_logging.error('spx_ticks', 'tick.command_failed',
                              'tick command failed', exception=exc,
                              command='daily')

    For a failure record without an exception object, supply
    ``error_type`` and ``error`` as fields; no ``traceback`` field is
    emitted::

        app_logging.error('maintain_all', 'scheduler.failed',
                          'could not write state',
                          error_type='OSError', error='disk full')

    ``error`` is also the way to emit a non-failure ``ERROR`` record such
    as an ``error``-severity audit finding.

Logging calls are defensive: a formatting, serialization, or handler
failure is swallowed so logging never changes application correctness or
hides an exception already being handled.
"""

import datetime as _datetime
import json as _json
import logging as _logging
import logging.handlers as _logging_handlers
import math as _math
import os as _os
import traceback as _traceback

__all__ = ['configure', 'info', 'warn', 'error']

_ENVELOPE_KEYS = frozenset({'ts', 'level', 'event', 'message'})
_LOG_RECORD_ATTRS = frozenset(
    _logging.LogRecord('', 0, '', 0, '', (), None).__dict__
) | frozenset({'message', 'asctime', 'event', '_app_fields'})


def _stringify(value):
    try:
        return str(value)
    except Exception:
        try:
            return repr(value)
        except Exception:
            return '<unserializable %s>' % type(value).__name__


def _json_safe(value, seen=None):
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if _math.isfinite(value) else str(value)
    if isinstance(value, (dict, list, tuple)):
        if seen is None:
            seen = set()
        marker = id(value)
        if marker in seen:
            return '<circular>'
        seen.add(marker)
        try:
            if isinstance(value, dict):
                return {
                    (key if isinstance(key, str) else _stringify(key)):
                    _json_safe(item, seen)
                    for key, item in value.items()
                }
            return [_json_safe(item, seen) for item in value]
        finally:
            seen.discard(marker)
    return _stringify(value)


def _format_timestamp(record):
    try:
        moment = _datetime.datetime.fromtimestamp(
            record.created, tz=_datetime.timezone.utc
        )
    except Exception:
        moment = _datetime.datetime.now(_datetime.timezone.utc)
    return moment.isoformat(timespec='milliseconds')


class _NdjsonFormatter(_logging.Formatter):
    def format(self, record):
        fields = getattr(record, '_app_fields', {})
        if not isinstance(fields, dict):
            fields = {}
        level = {'WARNING': 'WARN'}.get(record.levelname, record.levelname)
        try:
            message_text = record.getMessage()
        except Exception:
            message_text = _stringify(getattr(record, 'msg', ''))
        payload = {
            'ts': _format_timestamp(record),
            'level': level,
            'event': _stringify(getattr(record, 'event', '')),
            'message': message_text,
        }
        for key, value in fields.items():
            if key in _ENVELOPE_KEYS:
                continue
            safe_key = key if isinstance(key, str) else _stringify(key)
            payload[safe_key] = _json_safe(value)
        return _json.dumps(
            payload,
            ensure_ascii=True,
            separators=(',', ':'),
            default=_stringify,
        )


_owned_attachments = []


def _close_owned_handlers():
    global _owned_attachments
    attachments = _owned_attachments
    _owned_attachments = []
    handlers = {}
    for logger, handler in attachments:
        try:
            logger.removeHandler(handler)
        except Exception:
            pass
        handlers[id(handler)] = handler
    for handler in handlers.values():
        try:
            handler.close()
        except Exception:
            pass


def _normalize_logger_names(logger_names):
    if len(logger_names) == 1 and not isinstance(logger_names[0], str):
        try:
            logger_names = tuple(logger_names[0])
        except TypeError:
            logger_names = (logger_names[0],)
    names = []
    for name in logger_names:
        if not isinstance(name, str) or not name:
            raise ValueError('logger names must be non-empty strings')
        if name not in names:
            names.append(name)
    if not names:
        raise ValueError('configure() requires at least one logger name')
    return names


def configure(log_path, *logger_names):
    names = _normalize_logger_names(logger_names)
    path = _os.fspath(log_path)
    directory = _os.path.dirname(_os.path.abspath(path))
    _os.makedirs(directory, exist_ok=True)
    _close_owned_handlers()
    formatter = _NdjsonFormatter()
    console_handler = _logging.StreamHandler()
    console_handler.setFormatter(formatter)
    console_handler.setLevel(_logging.INFO)
    file_handler = _logging_handlers.TimedRotatingFileHandler(
        path, when='midnight', backupCount=30, encoding='utf-8'
    )
    file_handler.setFormatter(formatter)
    file_handler.setLevel(_logging.INFO)
    for name in names:
        logger = _logging.getLogger(name)
        logger.setLevel(_logging.INFO)
        logger.propagate = False
        logger.addHandler(console_handler)
        logger.addHandler(file_handler)
        _owned_attachments.append((logger, console_handler))
        _owned_attachments.append((logger, file_handler))
    return path


def _emit(
    logger_name, level_method, event, message, fields, allow_traceback=False
):
    clean_fields = {}
    for key, value in fields.items():
        if key in _ENVELOPE_KEYS:
            continue
        if key == 'traceback' and not allow_traceback:
            continue
        clean_fields[key] = value
    extra = {'event': event, '_app_fields': clean_fields}
    for key, value in clean_fields.items():
        if key not in _LOG_RECORD_ATTRS:
            extra[key] = value
    try:
        logger = _logging.getLogger(logger_name)
        getattr(logger, level_method)(message, extra=extra)
    except Exception:
        pass


def info(logger_name, event, message, **fields):
    _emit(logger_name, 'info', event, message, fields)


def warn(logger_name, event, message, **fields):
    _emit(logger_name, 'warning', event, message, fields)


def _exception_fields(exception):
    error_type = type(exception).__name__
    error = _stringify(exception)
    try:
        formatted = _traceback.format_exception(
            type(exception),
            exception,
            getattr(exception, '__traceback__', None),
        )
    except Exception:
        try:
            formatted = _traceback.format_exception_only(
                type(exception), exception
            )
        except Exception:
            formatted = [error]
    return {
        'error_type': error_type,
        'error': error,
        'traceback': ''.join(formatted),
    }


def error(logger_name, event, message, exception=None, **fields):
    if exception is not None:
        fields = dict(fields)
        fields.update(_exception_fields(exception))
        _emit(
            logger_name,
            'error',
            event,
            message,
            fields,
            allow_traceback=True,
        )
    else:
        _emit(logger_name, 'error', event, message, fields)
