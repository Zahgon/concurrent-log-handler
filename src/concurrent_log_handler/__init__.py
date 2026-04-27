#!/usr/bin/env python
#
# Copyright 2013, 2025 Lowell Alleman, Preston Landers, and contributors
#
#   Licensed under the Apache License, Version 2.0 (the "License"); you may not
#   use this file except in compliance with the License. You may obtain a copy
#   of the License at http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
#   WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
#   License for the specific language governing permissions and limitations
#   under the License.

"""concurrent_log_handler: A smart replacement for the standard RotatingFileHandler

ConcurrentRotatingFileHandler:  This class is a log handler which is a drop-in
replacement for the python standard log handler 'RotateFileHandler', the primary
difference being that this handler will continue to write to the same file if
the file cannot be rotated for some reason, whereas the RotatingFileHandler will
strictly adhere to the maximum file size.  Unfortunately, if you are using the
RotatingFileHandler on Windows, you will find that once an attempted rotation
fails, all subsequent log messages are dropped.  The other major advantage of
this module is that multiple processes can safely write to a single log file.

To put it another way:  This module's top priority is preserving your log
records, whereas the standard library attempts to limit disk usage, which can
potentially drop log messages. If you are trying to determine which module to
use, there are number of considerations: What is most important: strict disk
space usage or preservation of log messages? What OSes are you supporting? Can
you afford to have processes blocked by file locks?

Concurrent access is handled by using file locks, which should ensure that log
messages are not dropped or clobbered. This means that a file lock is acquired
and released for every log message that is written to disk. (On Windows, you may
also run into a temporary situation where the log file must be opened and closed
for each log message.) This can have potentially performance implications. In my
testing, performance was more than adequate, but if you need a high-volume or
low-latency solution, I suggest you look elsewhere.

Warning: see notes in the README.md about changing rotation settings like maxBytes.
If different processes are writing to the same file, they should all have the same
settings at the same time, or unexpected behavior may result. This may mean that if you
change the logging settings at any point you may need to restart your app service
so that all processes are using the same settings at the same time.

This module currently only support the 'nt' and 'posix' platforms due to the
usage of the portalocker module.  I do not have access to any other platforms
for testing, patches are welcome.

See the README file for an example usage of this module.

This module supports Python 3.6 and later.
(Support for older version was dropped in 0.9.23.)
"""

import datetime
import errno
import logging
import os
import sys
import tempfile
import threading
import time
import traceback
import warnings
from contextlib import contextmanager, suppress
from io import TextIOWrapper
from logging.handlers import BaseRotatingHandler, TimedRotatingFileHandler
from typing import TYPE_CHECKING, Dict, Generator, List, Optional, Tuple, Union

from portalocker import LOCK_EX, lock, unlock

try:
    import grp
    import pwd
except ImportError:
    pwd = grp = None  # type: ignore[assignment]

# Random numbers for rotation temp file names, using secrets module if available (Python 3.6).
# Otherwise use `random.SystemRandom` if available, then fall back on `random.Random`.
try:
    from secrets import randbits
except ImportError:
    import random

    if hasattr(random, "SystemRandom"):  # May not be present in all Python editions
        # Should be safe to reuse `SystemRandom` - not software state dependant
        randbits = random.SystemRandom().getrandbits
    else:



try:
    import gzip
except ImportError:
    gzip = None  # type: ignore[assignment]

__all__ = [
    "ConcurrentRotatingFileHandler",
    "ConcurrentTimedRotatingFileHandler",
]

HAS_CHOWN: bool = hasattr(os, "chown")
HAS_CHMOD: bool = hasattr(os, "chmod")

LogFilenameType = Union[str, os.PathLike]

# Store references to built-in functions that we need during shutdown.
# During interpreter shutdown, these names might be set to None in the global namespace,
# causing NameError when code runs in __del__ or atexit handlers.
_open = open
_os_open = os.open


class ConcurrentRotatingFileHandler(BaseRotatingHandler):
    """Handler for logging to a set of files, which switches from one file to the
    next when the current file reaches a certain size. Multiple processes can
    write to the log file concurrently, but this may mean that the file will
    exceed the given size.
    """

    def __init__(  # noqa: PLR0913
        self,
        filename: LogFilenameType,
        mode: str = "a",
        maxBytes: int = 0,
        backupCount: int = 0,
        encoding: Optional[str] = None,
        debug: bool = False,
        delay: None = None,
        use_gzip: bool = False,
        owner: Optional[Tuple[str, str]] = None,
        chmod: Optional[int] = None,
        umask: Optional[int] = None,
        newline: Optional[str] = None,
        terminator: str = "\n",
        unicode_error_policy: str = "ignore",
        lock_file_directory: Optional[str] = None,
        keep_file_open: bool = True,  # New parameter, default to True for better performance
    ):
        """Open the specified file and use it as the stream for logging.

        :param filename: name of the log file to output to.
        :param mode: write mode: defaults to 'a' for text append
        :param maxBytes: rotate the file at this size in bytes
        :param backupCount: number of rotated files to keep before deleting.
            Avoid setting this very high, probably 20 or less, and prefer setting maxBytes higher.
            A very large number of rollover files can slow down the rollover enough to cause
            problems due to the mass file renaming while the main lock is held.
        :param encoding: text encoding for logfile
        :param debug: add extra debug statements to this class (for development)
        :param delay: DEPRECATED: value is ignored
        :param use_gzip: automatically gzip rotated logs if available.
        :param owner: 2 element sequence with (user owner, group owner) of log files.  (Unix only)
        :param chmod: permission of log files.  (Unix only)
        :param umask: umask settings to temporarily make when creating log files.
            This is an alternative to chmod. It is mainly for Unix systems but
            can also be used on Windows. The Windows security model is more complex
            and this is not the same as changing access control entries.
        :param newline: None (default): use CRLF on Windows, LF on Unix. Set to '' for
        no translation, in which case the 'terminator' argument determines the line ending.
        :param terminator: set to '\r\n' along with newline='' to force Windows style
        newlines regardless of OS platform.
        :param unicode_error_policy: should be one of 'ignore', 'replace', 'strict'
        Determines what happens when a message is written to the log that the stream encoding
        doesn't support. Default is to ignore, i.e., drop the unusable characters.
        :param lock_file_directory: name of directory for all lock files as alternative
        living space; this is useful for when the main log files reside in a cloud synced
        drive like Dropbox, OneDrive, Google Docs, etc., which may prevent the lock files
        from working correctly. The lock file must be accessible to all processes writing
        to a shared log, including across all different hosts (machines).
        :param keep_file_open: keep the log file and lock file open between writes for better
        performance (default: True). When set to False, reverts to the original behavior
        of opening and closing the file for each log message.

        By default, the file grows indefinitely. You can specify particular
        values of maxBytes and backupCount to allow the file to rollover at
        a predetermined size.

        Rollover occurs whenever the current log file is nearly maxBytes in
        length. If backupCount is >= 1, the system will successively create
        new files with the same pathname as the base file, but with extensions
        ".1", ".2" etc. appended to it. For example, with a backupCount of 5
        and a base file name of "app.log", you would get "app.log",
        "app.log.1", "app.log.2", ... through to "app.log.5". The file being
        written to is always "app.log" - when it gets filled up, it is closed
        and renamed to "app.log.1", and if files "app.log.1", "app.log.2" etc.
        exist, then they are renamed to "app.log.2", "app.log.3" etc.
        respectively.

        If maxBytes is zero, rollover never occurs.

        This log handler assumes that all concurrent processes logging to a
        single file will are using only this class, and that the exact same
        parameters are provided to each instance of this class.  If, for
        example, two different processes are using this class, but with
        different values for 'maxBytes' or 'backupCount', then odd behavior is
        expected. The same is true if this class is used by one application, but
        the RotatingFileHandler is used by another.
        """
        self._debug = debug

        # Save user preference and set platform-specific behavior
        self.user_keep_file_open_preference = keep_file_open
        # Determine if the main LOG stream should actually be kept open
        self._actual_keep_log_stream_open = self.user_keep_file_open_preference
        self._windows_override_warning = None
        if os.name == "nt" and self.user_keep_file_open_preference:
            # On Windows, keeping the main log stream open by multiple processes
            # prevents renaming during rollover. Force it closed after a write.
            self._actual_keep_log_stream_open = False
            if self._debug:
                # Store message for potential later logging if needed
                self._windows_override_warning = (
                    "Note: On Windows, 'keep_file_open=True' for the main log stream "
                    "is overridden to 'False' internally to allow file rotation. "
                    "The lock file may still be kept open based on this preference."
                )

        # For the LOCK file, we try to honor the user's preference
        self._actual_keep_lock_file_open = self.user_keep_file_open_preference

        # noinspection PyTypeChecker
        self.stream: Optional[TextIOWrapper] = None  # type: ignore[assignment]
        self.stream_lock: Optional[TextIOWrapper] = None
        self.owner = owner
        self.chmod = chmod
        self.umask = umask
        self._set_uid: Optional[int] = None
        self._set_gid: Optional[int] = None
        self.maxBytes = maxBytes
        self.backupCount = backupCount
        self.newline = newline
        self.is_posix = os.name == "posix"

        self.use_gzip = bool(gzip and use_gzip)
        self.gzip_buffer = 8096
        self.maxLockAttempts = 20

        if unicode_error_policy not in ("ignore", "replace", "strict"):
            unicode_error_policy = "ignore"
            warnings.warn(
                "Invalid unicode_error_policy for concurrent_log_handler: "
                "must be ignore, replace, or strict. Defaulting to ignore.",
                UserWarning,
                stacklevel=3,
            )
        self.unicode_error_policy = unicode_error_policy

        if delay not in (None, True):
            warnings.warn(
                "concurrent_log_handler parameter `delay` is now ignored and implied as True, "
                "please remove from your config.",
                DeprecationWarning,
                stacklevel=3,
            )

        # Construct the handler with the given arguments in "delayed" mode
        # because we will handle opening the file as needed. File name
        # handling is done by FileHandler since Python 2.5.
        super(ConcurrentRotatingFileHandler, self).__init__(
            filename, mode, encoding=encoding, delay=True
        )

        self.terminator = terminator or "\n"

        if self.owner and HAS_CHOWN and pwd and grp:
            self._set_uid = pwd.getpwnam(  # pyright: ignore[reportAttributeAccessIssue]
                self.owner[0]
            ).pw_uid
            self._set_gid = grp.getgrnam(  # pyright: ignore[reportAttributeAccessIssue]
                self.owner[1]
            ).gr_gid

        self.lockFilename = self.getLockFilename(lock_file_directory)
        self.is_locked = False
        # In-process thread serialisation.  flock() is per-open-file-description
        # and does NOT serialise threads that share the same FD.  The RLock here
        # fills that gap and makes emit() safe to call directly from concurrent
        # threads (the standard Loggerâ†’Handler.handle() path also uses an RLock
        # from logging.Handler, but we can't rely on that always being held).
        # RLock (rather than Lock) lets the same thread re-enter _do_lock() via
        # recursive logging without deadlocking.
        self._thread_lock: threading.RLock = threading.RLock()
        # Capture the PID at creation so we can detect if this handler is later
        # used in a forked child process.  flock() locks are per-open-file-
        # description; when a child inherits the parent's lock-file FD the two
        # processes share the same description and therefore appear to both hold
        # the lock simultaneously.  We detect the fork in _do_lock() and reopen
        # the file to obtain an independent description.
        self._creation_pid: int = os.getpid()

        # This is primarily for the benefit of the unit tests.
        self.num_rollovers = 0

        # Log the Windows warning now if debug is enabled
        if self._debug and self._windows_override_warning:
            self._console_log(self._windows_override_warning, stack=False)

    def getLockFilename(self, lock_file_directory: Optional[str]) -> str:
        """
        Decide the lock filename. If the logfile is file.log, then we use `.__file.lock` and
        not `file.log.lock`. This only removes the extension if it's `*.log`.

        :param lock_file_directory: name of the directory for alternative living space of lock files
        :return: the path to the lock file.
        """
        pass


    @staticmethod
    def __create_lock_directory__(lock_file_directory: str) -> None:
        if not os.path.exists(lock_file_directory):
            try:
                os.makedirs(lock_file_directory)
            except OSError as err:
                if err.errno != errno.EEXIST:
                    # If directory already exists, then we're done. Everything else is fishy...
                    raise




    def do_open(self, mode: Optional[str] = None) -> TextIOWrapper:
        """
        Open the current base file with the (original) mode and encoding.
        Return the resulting stream.

        Note:  Copied from stdlib.  Added option to override 'mode'
        """
        pass

    @contextmanager
    def _alter_umask(self) -> Generator:
        """Temporarily alter umask to custom setting, if applicable"""
        pass

    def _close(self) -> None:
        """Close file stream. The stream will be reopened as needed."""
        pass


    def emit(self, record: logging.LogRecord) -> None:
        """Emit a record.

        Override from parent class to handle file locking for the duration of rollover and write.
        This also does the formatting *before* locks are obtained, in case the format itself does
        logging calls from within. Rollover also occurs while the lock is held.
        """
        pass

    def _check_stream(self) -> None:
        """
        Check that the stream is still valid on POSIX if keep_file_open is active.
        If stale (inode/device changed), close it to force reopen in do_write.
        """
        pass

    def flush(self) -> None:
        """Flush the stream if it exists."""
        pass

    def do_write(self, msg: str) -> None:
        """Handling writing an individual record; we do a fresh open every time
        if not keeping the file open, otherwise reuse the existing stream.
        This assumes emit() has already locked the file."""
        pass



    def close(self) -> None:
        """Close log stream and stream_lock."""
        pass

    def doRollover(self) -> None:  # noqa: C901, PLR0912, PLR0915
        """
        Do a rollover, as described in __init__().
        """
        pass

    def shouldRollover(self, record: logging.LogRecord) -> bool:  # noqa: ARG002
        """
        Determine if rollover should occur.

        For those that are keeping track. This differs from the standard
        library's RotatingLogHandler class. Because there is no promise to keep
        the file size under maxBytes we ignore the length of the current record.
        TODO: should we reconsider this and make it more exact?
        """
        pass


            # else: original input_filename is preserved if gzip failed


    def _atomic_create_with_perms(self, target_path: str) -> bool:
        """Pre-create *target_path* atomically with the configured ownership
        and permissions, so the file never appears in the filesystem with
        intermediate (umask-derived) perms.

        Without this, _open_lockfile() / do_open() / the gzip rotation path
        all create files using the configured umask and call
        _do_chown_and_chmod() afterward to apply the target perms. Between
        creation and chmod, a different-user process that opens the file
        gets PermissionError because the umask-derived perms are too
        restrictive. See tests/test_perm_race.py.

        Strategy: create a tempfile in the same directory (so it lands on
        the same filesystem), apply chown/chmod to it, then atomically
        link it into place under the target name. POSIX guarantees
        os.link() is atomic and refuses to overwrite. Other processes
        therefore only ever see the file with correct perms or not at all.

        The tempfile path is then unlinked: on POSIX the inode survives
        because the target name still references it; on Windows os.rename()
        is used instead and the tempfile is consumed by the rename.

        Returns True if this call created the target file, False otherwise
        (no perms configured, file already exists, or another process
        won the race). Callers should always proceed with their normal
        open afterward; this helper only ensures the file has the right
        perms by the time anyone else can see it.
        """
        pass


# noinspection PyProtectedMember
class ConcurrentTimedRotatingFileHandler(TimedRotatingFileHandler):
    # Define a reasonable minimum timestamp, e.g., Jan 1, 2000 00:00:00 UTC
    MIN_VALID_TIMESTAMP = 946684800

    """A time-based rotating log handler that supports concurrent access across
    multiple processes or hosts (using logs on a shared network drive).

    You can also include size-based rotation by setting maxBytes > 0.
    WARNING: if you only want time-based rollover and NOT also size-based, set maxBytes=0,
    which is already the default.
    Please note that when size-based rotation is done, it still uses the naming scheme
    of the time-based rotation. If multiple rotations had to be done within the timeframe of
    the time-based rollover name, then a number like ".1" will be appended to the end of the name.

    Note that `errors` is ignored unless using Python 3.9 or later.
    """

    def __init__(  # type: ignore[no-untyped-def] # noqa: PLR0913
        self,
        filename: LogFilenameType,
        when: str = "h",
        interval: int = 1,
        backupCount: int = 0,
        encoding: Optional[str] = None,
        delay: bool = False,
        utc: bool = False,
        atTime: Optional[datetime.time] = None,
        errors: Optional[str] = None,
        maxBytes: int = 0,
        use_gzip: bool = False,
        owner: Optional[Tuple[str, str]] = None,
        chmod: Optional[int] = None,
        umask: Optional[int] = None,
        newline: Optional[str] = None,
        terminator: str = "\n",
        unicode_error_policy: str = "ignore",
        lock_file_directory: Optional[str] = None,
        keep_file_open: bool = True,  # New parameter, default to True for better performance
        **kwargs,
    ):
        kwargs.pop("mode", None)
        trfh_kwargs: Dict[str, Optional[str]] = {}
        if sys.version_info >= (3, 9):
            trfh_kwargs["errors"] = errors
        TimedRotatingFileHandler.__init__(
            self,
            filename,
            when=when,
            interval=interval,
            backupCount=backupCount,
            encoding=encoding,
            delay=delay,
            utc=utc,
            atTime=atTime,
            **trfh_kwargs,
        )
        self.clh = ConcurrentRotatingFileHandler(
            filename,
            mode="a",
            backupCount=backupCount,
            encoding=encoding,
            delay=None,
            maxBytes=maxBytes,
            use_gzip=use_gzip,
            owner=owner,
            chmod=chmod,
            umask=umask,
            newline=newline,
            terminator=terminator,
            unicode_error_policy=unicode_error_policy,
            lock_file_directory=lock_file_directory,
            keep_file_open=keep_file_open,  # Pass through to the ConcurrentRotatingFileHandler
            **kwargs,
        )
        self.num_rollovers = 0
        self.__internal_close()
        self.finalize_handler_configuration()
        self.initialize_rollover_time()



    def _get_current_time(self) -> int:
        """Gets the current time as an integer timestamp, with validation and a recovery attempt."""
        pass

    def emit(self, record: logging.LogRecord) -> None:
        """
        Emit a record.

        Override from parent class to handle file locking for the duration of rollover and write.
        This also does the formatting *before* locks are obtained, in case the format itself does
        logging calls from within. Rollover also occurs while the lock is held.
        """
        pass


    def write_rollover_time(self) -> None:
        """Write the next rollover time (current value of self.rolloverAt) to the lock file."""
        pass

    def finalize_handler_configuration(self) -> None:
        """Hook method called during initialization, after parent class setup but
        before the first potential rollover.

        Subclasses can override this method to customize handler configuration such as
        self.suffix, self.namer, or other attributes before initialize_rollover_time()
        is called (which may trigger an initial rollover if the time is in the past).

        Example:
            class CustomHandler(ConcurrentTimedRotatingFileHandler):
                def finalize_handler_configuration(self):
                    super().finalize_handler_configuration()
                    self.suffix = "%Y-%m-%d_%H-%M-%S.log"
        """

    def initialize_rollover_time(self) -> None:
        """Run by the __init__ to read an existing rollover time from the lockfile,
        and if it can't do that, compute and write a new one."""
        pass

    def shouldRollover(self, record: logging.LogRecord) -> bool:
        """
        Determine if the rollover should occur. This implementation uses the
        validated _get_current_time() for the time-based check.
        """
        pass

    def doRollover(self) -> None:  # noqa: C901, PLR0912, PLR0915
        """
        do a rollover; in this case, a date/time stamp is appended to the filename
        when the rollover happens.  However, you want the file to be named for the
        start of the interval, not the current time.  If there is a backup count,
        then we have to get a list of matching filenames, sort them and remove
        the one with the oldest suffix.

        This code was adapted from the TimedRotatingFileHandler class from Python 3.11.
        """
        pass

    def getFilesToDelete(self) -> List[str]:  # noqa: C901
        """
        Determine the files to delete when rolling over.
        This version correctly parses filenames with date/time stamps and optional
        counters, and safely ignores files with malformed dates instead of
        falling back to modification time.

        NOTE: Only files matching the current rotation format will be considered
        for deletion. If you change the rotation interval (e.g., from daily to
        hourly), old files with different formats will be preserved and must be
        manually cleaned up.
        """
        pass

    def close(self) -> None:
        """Close all resources."""
        pass


# Publish these classes to the "logging.handlers" module, so they can be used
# from a logging config file via logging.config.fileConfig().
import logging.handlers  # noqa: E402

logging.handlers.ConcurrentRotatingFileHandler = ConcurrentRotatingFileHandler  # type: ignore[attr-defined]
logging.handlers.ConcurrentTimedRotatingFileHandler = ConcurrentTimedRotatingFileHandler  # type: ignore[attr-defined]
