# Single resident maintenance scheduler

`maintainAll.py` replaces manual runs of the three update scripts with one resident Python process that owns the schedule, serializes all IBKR historical requests, runs timed lanes, and uses remaining time for backfill. A single process was chosen because IBKR historical pacing is account-wide (55 requests per 10 minutes) and `interface_ibkr`'s pacing ledger is in-process; running the collectors as children or separate OS-scheduled invocations would each start a fresh ledger and could exceed the account budget, and a resident loop lets backfill yield at safe checkpoints the moment a timed lane becomes due.

## Considered Options

- One resident scheduler process importing the existing collectors (chosen).
- Resident supervisor launching existing scripts as subprocesses: minimal script changes, but needs a cross-process pacing coordinator, a Windows-friendly stop protocol, and management of three log streams.
- OS-scheduled dispatcher running `maintainAll.py` in short bounded pieces: survives reboots without a resident process, but pacing state must persist across invocations, every run pays IBKR connect cost, and scheduling becomes split between the process and Task Scheduler.

## Consequences

- Entry points are refactored into callable functions that accept a connection, return progress, and raise instead of calling `exit()`, while staying runnable manually for one-off work.
- Existing Python entry points must not run alongside `maintainAll.py`; one process owns all historical IBKR requests.
- Starting at logon through Windows Task Scheduler is an operational option, not part of the scheduler itself.
