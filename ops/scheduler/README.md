# The off-GitHub scheduler

GitHub has been starting r-observatory's scheduled workflows many hours late. In
December 2026 cran-downloads, set for 07:00 UTC, started between 15:44 and 23:51,
later each day, and the hourly merge ran one to three times a day. With the
sources finishing in the evening or after midnight, and the merge missing whole
evenings, v2026-12-08 stayed the latest release for three days while every run
was green. Moving the crons does not help: r-mailing-lists, whose crons sit on
odd minutes, was just as late.

`scheduler.py` runs every five minutes on the observe.rstats.dev origin. It
starts each workflow in `schedule.txt` at its time, with `workflow_dispatch`.

## How it fits with GitHub's own schedule

Every workflow here keeps its `schedule:` trigger, so GitHub still sends its late
run. Each one has a `guard` job. When a scheduled run arrives and a run started
off GitHub has succeeded, or is still going, within a little under the gap
between runs (`WITHIN_MIN`), the guard stands the late run down, so the work
runs once.

| Situation | What runs |
|---|---|
| The origin starts it on time | The on-time run. GitHub's late run stands down. |
| The origin is down, or its token has lapsed | GitHub's late run, as before this existed. |
| The on-time run failed | GitHub's late run, which then acts as a retry. |
| GitHub delivers on time after all | GitHub's run. The scheduler sees it and does not start another. |

A guard that fails or cannot read the run history lets the run go ahead. A
duplicate costs a run, a skipped run can cost the day.

The merge (`data/merge.yml`) has no guard because readiness is its guard. It is
started at half past every hour from 18:00 to 23:30 UTC with
`ignore_readiness=false`, so readiness decides exactly as it does for a
scheduled run.

Weekly and monthly schedules stay with GitHub, where starting hours late does
not matter.

## Changing a schedule

A cron is written in three places: the workflow's `schedule:`, its guard's
`TAKEN_OVER`, and `schedule.txt`. Change all three. `scheduler.py --check` reads
every listed workflow on `main` and reports any cron, input or guard that no
longer matches.

## On the host

Everything is in `~/observatory-scheduler/` on `observe-prod`:

| File | |
|---|---|
| `scheduler.py`, `schedule.txt` | Copied from this folder. |
| `token` | Mode 600. Refused if anyone else can read it. |
| `state.json` | The last slot each line has dealt with. |
| `scheduler.log` | One line per decision, trimmed at 512 KiB. Failures also go to stderr, which `at` mails to the account. |

The host's clock is US Pacific, but the script works in UTC itself and the host
only sets the pace, so a daylight-saving change does nothing.

### How it keeps running: `at`, not cron

The host's cron daemon does not run this account's crontab. On 2026-12-11 a line
set for every minute never ran, with or without a `MAILTO` line, while an `at`
job in the same account ran on time. Why is not visible without root.

So each run, started with `--chain`, first queues the next one with `at`, five
minutes on, in `at` queue `s`:

- It queues one only when none is waiting. If two chains ever form, the first of
  the two to run finds the other's job waiting and queues none, so they merge.
- It queues before reading the token or the schedule, so a lapsed token does not
  end the chain. Once a new token is in place, the next run picks it up.
- If `at` refuses, the log says `CHAIN ... nothing will run this again until it
  is started by hand`.

To start the chain, or restart it after the host is rebuilt or the account is
moved to another server:

```sh
ssh observe-prod 'python3 ~/observatory-scheduler/scheduler.py --chain'
```

The crontab still holds
`*/5 * * * * /usr/bin/python3 $HOME/observatory-scheduler/scheduler.py --chain`.
It does nothing today. If the daemon ever runs it, it restarts a lost chain, and
the lock and `state.json` keep the two from starting anything twice.

To install or update, from a checkout of this repository:

```sh
ssh observe-prod 'mkdir -p ~/observatory-scheduler && chmod 700 ~/observatory-scheduler'
scp ops/scheduler/scheduler.py ops/scheduler/schedule.txt observe-prod:observatory-scheduler/
ssh observe-prod 'python3 ~/observatory-scheduler/scheduler.py --check'
ssh observe-prod 'python3 ~/observatory-scheduler/scheduler.py --dry-run'
```

### The token

It is a fine-grained personal access token:

- **Resource owner:** r-observatory.
- **Repository access:** only the repositories `schedule.txt` lists.
- **Permissions:** Actions read and write, to list runs and start them. Contents read-only, so `--check` can read the workflows.

Keep it in the macOS keychain as `observatory-scheduler-token`, and send it to
the host on stdin. That way it never appears on a command line or in a shell
history:

```sh
security find-generic-password -s observatory-scheduler-token -w \
  | ssh observe-prod 'umask 077; cat > ~/observatory-scheduler/token'
```

When the token lapses, the log fills with `FAIL ... HTTP 401` and GitHub's late
runs carry on alone. The site keeps updating, just late. Make a new token and
send it the same way.

## Checking on it

```sh
ssh observe-prod 'tail -30 ~/observatory-scheduler/scheduler.log'
ssh observe-prod 'atq -q s'    # the next run, waiting: always exactly one
```

To stop it: `ssh observe-prod 'atrm $(atq -q s | cut -f1)'`.

A late scheduled run that stood down says so in its guard job's log:
"A run started off GitHub since ... has done or is doing this work".
