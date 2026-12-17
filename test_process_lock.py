import os
import tempfile
import unittest

from process_lock import acquire_lock, process_lock, release_lock


class TestProcessLock(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def test_second_acquire_fails_and_release_allows_reacquire(self):
        path = os.path.join(self.tmp.name, 'state.db.lock')
        handle = acquire_lock(path)
        try:
            self.assertTrue(os.path.exists(path))
            with self.assertRaises(RuntimeError):
                acquire_lock(path)
        finally:
            release_lock(handle, path)

        self.assertFalse(os.path.exists(path))
        again = acquire_lock(path)
        release_lock(again, path)

    def test_lock_file_in_missing_directory_is_removed_on_release(self):
        path = os.path.join(self.tmp.name, 'nested', 'state.db.lock')
        handle = acquire_lock(path)
        self.assertTrue(os.path.exists(path))
        release_lock(handle, path)
        self.assertFalse(os.path.exists(path))

    def test_stale_lock_file_does_not_block_a_new_acquire(self):
        path = os.path.join(self.tmp.name, 'stale.lock')
        with open(path, 'w', encoding='utf-8'):
            pass

        handle = acquire_lock(path)
        release_lock(handle, path)
        self.assertFalse(os.path.exists(path))

    def test_process_lock_context_manager_releases_after_error(self):
        path = os.path.join(self.tmp.name, 'state.db.lock')
        with self.assertRaises(ValueError):
            with process_lock(path):
                self.assertTrue(os.path.exists(path))
                raise ValueError('boom')

        self.assertFalse(os.path.exists(path))
        handle = acquire_lock(path)
        release_lock(handle, path)


if __name__ == '__main__':
    unittest.main()
