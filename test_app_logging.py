import contextlib
import datetime
import io
import json
import logging
import logging.handlers
import os
import tempfile
import unittest
from unittest.mock import patch

import app_logging


class AppLoggingContractTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.log_path = os.path.join(
            self._tmp.name, 'logs', 'maintain_all.log'
        )
        self.addCleanup(self._reset_loggers)
        self._stderr = io.StringIO()
        self._stderr_redirect = contextlib.redirect_stderr(self._stderr)
        self._stderr_redirect.__enter__()
        self.addCleanup(self._stderr_redirect.__exit__, None, None, None)

    @staticmethod
    def _reset_loggers():
        for name in ('maintain_all', 'spx_ticks'):
            logger = logging.getLogger(name)
            for handler in list(logger.handlers):
                handler.close()
                logger.removeHandler(handler)
            logger.setLevel(logging.NOTSET)
            logger.propagate = True

    def _records(self, path=None):
        with open(path or self.log_path, encoding='utf-8') as handle:
            lines = [line for line in handle if line.strip()]
        return [json.loads(line) for line in lines]

    def test_info_writes_ndjson_record_with_envelope_and_flat_context(self):
        app_logging.configure(self.log_path, 'maintain_all')

        app_logging.info(
            'maintain_all',
            'scheduler.started',
            'scheduler started',
            command='run',
            pid=1234,
        )

        records = self._records()
        self.assertEqual(len(records), 1)
        record = records[0]
        self.assertEqual(record['level'], 'INFO')
        self.assertEqual(record['event'], 'scheduler.started')
        self.assertEqual(record['message'], 'scheduler started')
        self.assertEqual(record['command'], 'run')
        self.assertEqual(record['pid'], 1234)
        self.assertNotIn('context', record)

    def test_timestamp_is_timezone_aware_iso8601_with_milliseconds(self):
        app_logging.configure(self.log_path, 'maintain_all')

        app_logging.info('maintain_all', 'test.event', 'hello')

        ts = self._records()[0]['ts']
        self.assertRegex(
            ts,
            r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}'
            r'(?:Z|[+-]\d{2}:\d{2})$',
        )
        moment = datetime.datetime.fromisoformat(ts.replace('Z', '+00:00'))
        self.assertIsNotNone(moment.tzinfo)
        self.assertIsNotNone(moment.utcoffset())

    def test_warn_and_error_emit_warn_and_error_levels_with_error_fields(self):
        app_logging.configure(self.log_path, 'maintain_all')

        app_logging.warn(
            'maintain_all',
            'scheduler.retry',
            'lane failed; retrying later',
            lane='tick_latest',
            error_type='ConnectionError',
            error='TWS down',
        )
        app_logging.error(
            'maintain_all',
            'scheduler.failed',
            'could not write state',
            error_type='OSError',
            error='disk full',
        )

        records = self._records()
        self.assertEqual([record['level'] for record in records],
                         ['WARN', 'ERROR'])
        warn_record, error_record = records
        self.assertEqual(warn_record['event'], 'scheduler.retry')
        self.assertEqual(warn_record['lane'], 'tick_latest')
        self.assertEqual(warn_record['error_type'], 'ConnectionError')
        self.assertEqual(warn_record['error'], 'TWS down')
        self.assertNotIn('traceback', warn_record)
        self.assertEqual(error_record['event'], 'scheduler.failed')
        self.assertEqual(error_record['error_type'], 'OSError')
        self.assertEqual(error_record['error'], 'disk full')
        self.assertNotIn('traceback', error_record)

    def test_context_cannot_override_reserved_envelope_keys(self):
        app_logging.configure(self.log_path, 'maintain_all')

        app_logging.info(
            'maintain_all',
            'test.event',
            'actual message',
            ts='2000-01-01T00:00:00.000+00:00',
            level='DEBUG',
            lane='tick_latest',
        )

        record = self._records()[0]
        self.assertNotEqual(record['ts'], '2000-01-01T00:00:00.000+00:00')
        self.assertEqual(record['level'], 'INFO')
        self.assertEqual(record['event'], 'test.event')
        self.assertEqual(record['message'], 'actual message')
        self.assertEqual(record['lane'], 'tick_latest')

    def test_newlines_and_control_characters_are_escaped_in_ndjson(self):
        app_logging.configure(self.log_path, 'maintain_all')
        message = 'first line\nsecond line\r\t\x00\x1b[31mred\x85\u2028end'
        detail = 'detail\nwith\tcontrol\x01chars'

        app_logging.info(
            'maintain_all',
            'test.event',
            message,
            detail=detail,
        )

        with open(self.log_path, encoding='utf-8') as handle:
            raw = handle.read()
        lines = raw.splitlines()
        self.assertEqual(len(lines), 1)
        self.assertNotIn('\x00', lines[0])
        record = json.loads(lines[0])
        self.assertEqual(record['message'], message)
        self.assertEqual(record['detail'], detail)

    def test_non_serializable_context_values_are_rendered_safely(self):
        class Opaque:
            def __str__(self):
                return 'opaque-value'

        class BrokenStr:
            def __str__(self):
                raise RuntimeError('cannot render')

        app_logging.configure(self.log_path, 'maintain_all')
        circular = []
        circular.append(circular)

        app_logging.info(
            'maintain_all',
            'test.event',
            'hello',
            opaque=Opaque(),
            nested={'items': [1, Opaque()], 'flag': True},
            broken=BrokenStr(),
            circular=circular,
        )

        records = self._records()
        self.assertEqual(len(records), 1)
        record = records[0]
        self.assertEqual(record['opaque'], 'opaque-value')
        self.assertEqual(
            record['nested'], {'items': [1, 'opaque-value'], 'flag': True}
        )
        self.assertIsInstance(record['broken'], str)
        self.assertIsInstance(record['circular'], (list, str))

    def test_error_with_exception_records_error_fields_and_traceback(self):
        app_logging.configure(self.log_path, 'spx_ticks')

        def boundary():
            raise ValueError('boom')

        try:
            boundary()
        except ValueError as exc:
            app_logging.error(
                'spx_ticks',
                'tick.command_failed',
                'command failed',
                exception=exc,
                command='daily',
                error_type='ignored',
                error='ignored',
                traceback='ignored',
            )

        with open(self.log_path, encoding='utf-8') as handle:
            lines = handle.read().splitlines()
        self.assertEqual(len(lines), 1)
        record = json.loads(lines[0])
        self.assertEqual(record['level'], 'ERROR')
        self.assertEqual(record['event'], 'tick.command_failed')
        self.assertEqual(record['message'], 'command failed')
        self.assertEqual(record['command'], 'daily')
        self.assertEqual(record['error_type'], 'ValueError')
        self.assertEqual(record['error'], 'boom')
        self.assertIsInstance(record['traceback'], str)
        self.assertIn('Traceback (most recent call last):',
                      record['traceback'])
        self.assertIn('ValueError: boom', record['traceback'])
        self.assertIn('boundary', record['traceback'])

    def test_traceback_only_appears_when_exception_is_supplied(self):
        app_logging.configure(self.log_path, 'maintain_all')

        app_logging.warn(
            'maintain_all',
            'scheduler.disconnect_failed',
            'disconnect failed',
            error_type='OSError',
            error='socket closed',
            traceback='must not appear',
        )
        app_logging.error(
            'maintain_all',
            'scheduler.failed',
            'failed without exception',
            error_type='OSError',
            error='disk full',
            traceback='must not appear',
        )

        records = self._records()
        self.assertEqual([record['level'] for record in records],
                         ['WARN', 'ERROR'])
        for record in records:
            self.assertEqual(record['error_type'], 'OSError')
            self.assertIn('error', record)
            self.assertNotIn('traceback', record)

    def test_configure_writes_same_ndjson_to_stderr_and_file(self):
        stderr = io.StringIO()

        with contextlib.redirect_stderr(stderr):
            app_logging.configure(self.log_path, 'maintain_all')
            app_logging.info(
                'maintain_all',
                'test.event',
                'hello',
                lane='tick_latest',
            )

        self.assertTrue(os.path.exists(self.log_path))
        stderr_lines = [
            line for line in stderr.getvalue().splitlines() if line.strip()
        ]
        self.assertEqual(len(stderr_lines), 1)
        stderr_record = json.loads(stderr_lines[0])
        file_record = self._records()[0]
        self.assertEqual(stderr_record, file_record)
        self.assertEqual(stderr_record['event'], 'test.event')

    def test_configure_installs_midnight_rotation_with_30_backups(self):
        app_logging.configure(self.log_path, 'maintain_all')

        self.assertTrue(os.path.isdir(os.path.dirname(self.log_path)))
        self.assertTrue(os.path.exists(self.log_path))
        handlers = logging.getLogger('maintain_all').handlers
        self.assertEqual(len(handlers), 2)
        console_handlers = [
            handler
            for handler in handlers
            if isinstance(handler, logging.StreamHandler)
            and not isinstance(handler, logging.FileHandler)
        ]
        file_handlers = [
            handler
            for handler in handlers
            if isinstance(handler, logging.handlers.TimedRotatingFileHandler)
        ]
        self.assertEqual(len(console_handlers), 1)
        self.assertEqual(len(file_handlers), 1)
        file_handler = file_handlers[0]
        self.assertEqual(file_handler.when, 'MIDNIGHT')
        self.assertEqual(file_handler.backupCount, 30)
        self.assertEqual(file_handler.encoding, 'utf-8')
        self.assertEqual(
            os.path.abspath(file_handler.baseFilename),
            os.path.abspath(self.log_path),
        )

    def test_repeated_configuration_replaces_handlers_without_duplicates(self):
        second_path = os.path.join(self._tmp.name, 'logs', 'second.log')
        app_logging.configure(self.log_path, 'maintain_all')
        logger = logging.getLogger('maintain_all')
        first_handlers = list(logger.handlers)
        self.assertEqual(len(first_handlers), 2)
        app_logging.info('maintain_all', 'first.event', 'first')

        first_file = next(
            handler
            for handler in first_handlers
            if isinstance(handler, logging.handlers.TimedRotatingFileHandler)
        )
        with patch.object(
            first_file, 'close', wraps=first_file.close
        ) as close_spy:
            app_logging.configure(second_path, 'maintain_all')
        self.assertGreaterEqual(close_spy.call_count, 1)

        second_handlers = list(logger.handlers)
        self.assertEqual(len(second_handlers), 2)
        for handler in first_handlers:
            self.assertNotIn(handler, second_handlers)

        app_logging.info('maintain_all', 'second.event', 'second')
        self.assertEqual(
            [record['event'] for record in self._records(self.log_path)],
            ['first.event'],
        )
        self.assertEqual(
            [record['event'] for record in self._records(second_path)],
            ['second.event'],
        )

    def test_repeated_configuration_on_same_path_does_not_duplicate(self):
        app_logging.configure(self.log_path, 'spx_ticks')
        app_logging.info('spx_ticks', 'one', 'first')
        app_logging.configure(self.log_path, 'spx_ticks')
        app_logging.info('spx_ticks', 'two', 'second')

        records = self._records()
        self.assertEqual(
            [record['event'] for record in records], ['one', 'two']
        )

    def test_configuration_preserves_unrelated_handlers(self):
        class RecordingHandler(logging.Handler):
            def __init__(self):
                super().__init__()
                self.closed = False

            def emit(self, record):
                pass

            def close(self):
                self.closed = True
                super().close()

        logger = logging.getLogger('maintain_all')
        unrelated = RecordingHandler()
        logger.addHandler(unrelated)

        app_logging.configure(self.log_path, 'maintain_all')
        app_logging.configure(self.log_path, 'maintain_all')

        self.assertIn(unrelated, logger.handlers)
        self.assertFalse(unrelated.closed)
        self.assertEqual(len(logger.handlers), 3)

    def test_reconfiguration_cleans_loggers_configured_earlier(self):
        logger = logging.getLogger('maintain_all')
        unrelated = logging.NullHandler()
        app_logging.configure(self.log_path, 'maintain_all', 'spx_ticks')
        logger.addHandler(unrelated)
        self.assertEqual(len(logger.handlers), 3)

        second_path = os.path.join(self._tmp.name, 'logs', 'ticks.log')
        app_logging.configure(second_path, 'spx_ticks')

        self.assertEqual(logger.handlers, [unrelated])
        self.assertEqual(
            len(logging.getLogger('spx_ticks').handlers), 2
        )

    def test_named_loggers_work_with_unittest_assert_logs(self):
        app_logging.configure(self.log_path, 'maintain_all', 'spx_ticks')
        maintain_handlers = list(logging.getLogger('maintain_all').handlers)

        with self.assertLogs('maintain_all', level='INFO') as captured:
            app_logging.info(
                'maintain_all',
                'scheduler.started',
                'started',
                command='run',
            )
            app_logging.warn(
                'maintain_all',
                'scheduler.retry',
                'retrying',
                error_type='ConnectionError',
                error='TWS down',
            )
            app_logging.error(
                'maintain_all',
                'scheduler.failed',
                'failed',
                error_type='OSError',
                error='disk full',
            )

        self.assertEqual(
            [record.name for record in captured.records],
            ['maintain_all', 'maintain_all', 'maintain_all'],
        )
        self.assertEqual(
            [record.levelno for record in captured.records],
            [logging.INFO, logging.WARNING, logging.ERROR],
        )
        self.assertEqual(
            [getattr(record, 'event', None) for record in captured.records],
            ['scheduler.started', 'scheduler.retry', 'scheduler.failed'],
        )
        self.assertEqual(
            getattr(captured.records[0], 'command', None), 'run'
        )
        self.assertEqual(
            logging.getLogger('maintain_all').handlers, maintain_handlers
        )

        with self.assertLogs('spx_ticks', level='INFO') as captured:
            app_logging.info(
                'spx_ticks',
                'tick.command_started',
                'command started',
                command='status',
            )
        self.assertEqual(captured.records[0].name, 'spx_ticks')
        self.assertEqual(captured.records[0].getMessage(), 'command started')

    def test_public_api_is_narrow_and_has_no_debug_operation(self):
        self.assertEqual(
            app_logging.__all__,
            ['configure', 'info', 'warn', 'error'],
        )
        public_names = {
            name for name in dir(app_logging) if not name.startswith('_')
        }
        self.assertEqual(
            public_names, {'configure', 'info', 'warn', 'error'}
        )
        self.assertFalse(hasattr(app_logging, 'debug'))

    def test_configure_requires_separate_non_empty_string_logger_names(self):
        invalid_calls = (
            (),
            (['maintain_all', 'spx_ticks'],),
            ('',),
            ('maintain_all', 7),
            (None,),
        )
        for logger_names in invalid_calls:
            with self.subTest(logger_names=logger_names):
                with self.assertRaises(ValueError):
                    app_logging.configure(self.log_path, *logger_names)

        self.assertEqual(logging.getLogger('maintain_all').handlers, [])
        self.assertEqual(logging.getLogger('spx_ticks').handlers, [])

    def test_logging_failure_does_not_propagate_or_hide_exception(self):
        class FailingHandler(logging.Handler):
            def emit(self, record):
                raise RuntimeError('handler failed')

        logging.getLogger('maintain_all').addHandler(FailingHandler())
        app_logging.configure(self.log_path, 'maintain_all')

        try:
            raise ValueError('original')
        except ValueError as exc:
            app_logging.error(
                'maintain_all',
                'test.failed',
                'failed',
                exception=exc,
            )
        app_logging.info('maintain_all', 'test.info', 'info')
        app_logging.warn(
            'maintain_all',
            'test.warn',
            'warn',
            error_type='OSError',
            error='x',
        )


if __name__ == '__main__':
    unittest.main()
