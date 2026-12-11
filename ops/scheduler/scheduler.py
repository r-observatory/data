#!/usr/bin/env python3
"""Start r-observatory's scheduled workflows on time, from outside GitHub.

GitHub has been starting this organisation's scheduled workflows many hours
late. In December 2026 cran-downloads, set for 07:00 UTC, started between 15:44
and 23:51, later each day, and the merge, set hourly, ran one to three times a
day. Run every five minutes on the observe.rstats.dev origin, this starts each
workflow in schedule.txt at its time, with workflow_dispatch.

The late scheduled run GitHub still sends then finds the on-time one and stands
down in its guard job, so the work runs once. When this host is down there is
no on-time run, and the late scheduled run does the work as it always did.

Standard library only, because the origin is a shared host.

    scheduler.py             start whatever is due
    scheduler.py --chain     the same, first queuing the next run with at(1)
    scheduler.py --dry-run   say what is due, start nothing, record nothing
    scheduler.py --check     confirm every line still matches its workflow
"""

import argparse
import base64
import datetime as dt
import fcntl
import json
import os
import re
import shlex
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request

ORG = "r-observatory"
REF = "main"
API = "https://api.github.com"

# How far back a missed slot is still started. Cron runs this every five
# minutes; the margin covers a host that skipped a few. Past it the slot is
# left to GitHub's late scheduled run, which its guard lets through.
LOOKBACK = dt.timedelta(minutes=90)

HERE = os.path.dirname(os.path.abspath(__file__))
LOG_MAX_BYTES = 512 * 1024
LOG_KEEP_LINES = 2000


# --------------------------------------------------------------------------
# Cron expressions: the five standard fields, in UTC, as GitHub reads them
# --------------------------------------------------------------------------

FIELDS = (("minute", 0, 59), ("hour", 0, 23), ("day of month", 1, 31),
          ("month", 1, 12), ("day of week", 0, 7))


def parse_field(text, lo, hi):
    """The set of values a cron field allows: *, n, a-b, any of them /step, and lists."""
    values = set()
    for part in text.split(","):
        step = 1
        if "/" in part:
            part, step_text = part.split("/", 1)
            step = int(step_text)
            if step < 1:
                raise ValueError(f"step must be positive in {text!r}")
        if part == "*":
            a, b = lo, hi
        elif "-" in part:
            a, b = (int(x) for x in part.split("-", 1))
        else:
            a = int(part)
            b = hi if step > 1 else a
        if not lo <= a <= b <= hi:
            raise ValueError(f"{text!r} is outside {lo}-{hi}")
        values.update(range(a, b + 1, step))
    return frozenset(values)


class Cron:
    def __init__(self, expr):
        parts = expr.split()
        if len(parts) != 5:
            raise ValueError(f"a cron has five fields, not {len(parts)}: {expr!r}")
        self.expr = expr
        (self.minutes, self.hours, self.days, self.months, dows) = (
            parse_field(p, lo, hi) for p, (_, lo, hi) in zip(parts, FIELDS))
        self.dows = frozenset(d % 7 for d in dows)  # 7 is Sunday too
        self.days_any = parts[2] == "*"
        self.dows_any = parts[4] == "*"

    def matches(self, t):
        if t.minute not in self.minutes or t.hour not in self.hours:
            return False
        if t.month not in self.months:
            return False
        day = t.day in self.days
        dow = (t.weekday() + 1) % 7 in self.dows  # cron counts from Sunday = 0
        # As in cron: with both day fields restricted, either may match.
        if not self.days_any and not self.dows_any:
            return day or dow
        return day and dow

    def latest(self, now, lookback=LOOKBACK):
        """The most recent minute at or before `now` this cron names, within `lookback`."""
        t = now.replace(second=0, microsecond=0)
        while t >= now - lookback:
            if self.matches(t):
                return t
            t -= dt.timedelta(minutes=1)
        return None


# --------------------------------------------------------------------------
# The schedule
# --------------------------------------------------------------------------

class Entry:
    def __init__(self, cron, repo, workflow, inputs, catch_up=False, own_times=False):
        self.cron, self.repo, self.workflow = cron, repo, workflow
        self.inputs, self.catch_up, self.own_times = inputs, catch_up, own_times

    @property
    def key(self):
        return f"{self.repo}/{self.workflow} {self.cron.expr}"


def parse_schedule(text):
    entries = []
    for n, raw in enumerate(text.splitlines(), 1):
        line = raw.split("#", 1)[0].strip()
        if not line:
            continue
        words = line.split()
        if len(words) < 7:
            raise ValueError(f"line {n}: five cron fields, a repository and a workflow: {raw!r}")
        cron = Cron(" ".join(words[:5]))
        repo, workflow = words[5], words[6]
        if not workflow.endswith((".yml", ".yaml")):
            raise ValueError(f"line {n}: {workflow!r} is not a workflow file")
        inputs, catch_up, own_times = {}, False, False
        for word in words[7:]:
            if word == "catch-up":
                catch_up = True
            elif word == "own-times":
                own_times = True
            elif "=" in word:
                k, v = word.split("=", 1)
                inputs[k] = v
            else:
                raise ValueError(f"line {n}: {word!r} is not input=value, catch-up or own-times")
        entries.append(Entry(cron, repo, workflow, inputs, catch_up, own_times))
    return entries


# --------------------------------------------------------------------------
# GitHub
# --------------------------------------------------------------------------

def iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


class GitHub:
    def __init__(self, token):
        self.token = token

    def _request(self, method, path, body=None):
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(API + path, data=data, method=method, headers={
            "Authorization": f"Bearer {self.token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "r-observatory-scheduler",
        })
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as err:
            return err.code, err.read()

    def runs_since(self, repo, workflow, since, event=None, status=None):
        """How many runs of the workflow were created at or after `since`."""
        query = {"created": f">={iso(since)}", "per_page": "1"}
        if event:
            query["event"] = event
        if status:
            query["status"] = status
        path = (f"/repos/{ORG}/{repo}/actions/workflows/{workflow}/runs?"
                + urllib.parse.urlencode(query))
        code, body = self._request("GET", path)
        if code != 200:
            raise RuntimeError(f"listing runs answered HTTP {code}: {body[:200]!r}")
        return int(json.loads(body)["total_count"])

    def dispatch(self, repo, workflow, inputs):
        path = f"/repos/{ORG}/{repo}/actions/workflows/{workflow}/dispatches"
        code, body = self._request("POST", path, {"ref": REF, "inputs": inputs})
        if 200 <= code < 300:
            return True, ""
        return False, f"HTTP {code}: {body[:300]!r}"

    def workflow_text(self, repo, workflow):
        code, body = self._request(
            "GET", f"/repos/{ORG}/{repo}/contents/.github/workflows/{workflow}?ref={REF}")
        if code != 200:
            raise RuntimeError(f"reading the workflow answered HTTP {code}")
        return base64.b64decode(json.loads(body)["content"]).decode()


# --------------------------------------------------------------------------
# One pass
# --------------------------------------------------------------------------

def run(entries, state, now, gh, log, dry_run=False):
    """Start every entry whose latest slot has not been dealt with. Returns the
    number of failures; `state` is updated in place for each slot dealt with."""
    failures = 0
    day_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    for e in entries:
        slot = e.cron.latest(now)
        if slot is None or state.get(e.key, "") >= iso(slot):
            continue
        label = f"{e.repo}/{e.workflow} [{e.cron.expr}] {iso(slot)}"
        try:
            # GitHub delivered this slot itself, or a late run is arriving now.
            # Either way a run will do the work, and dispatching would double it.
            if gh.runs_since(e.repo, e.workflow, slot, event="schedule") > 0:
                log(f"{label}: GitHub started a scheduled run since the slot; leaving it that")
                state[e.key] = iso(slot)
                continue
            if e.catch_up and gh.runs_since(e.repo, e.workflow, day_start,
                                            status="success") > 0:
                log(f"{label}: catch-up not needed, a run already succeeded today")
                state[e.key] = iso(slot)
                continue
        except Exception as err:  # retried on the next pass, within LOOKBACK
            log(f"{label}: FAIL could not read the run history: {err}", error=True)
            failures += 1
            continue
        if dry_run:
            log(f"{label}: would start, inputs {e.inputs or 'none'}")
            continue
        ok, detail = gh.dispatch(e.repo, e.workflow, e.inputs)
        if ok:
            log(f"{label}: started, inputs {e.inputs or 'none'}")
            state[e.key] = iso(slot)
        else:
            log(f"{label}: FAIL could not start it: {detail}", error=True)
            failures += 1
    return failures


def check(entries, gh):
    """Problems with the schedule against the workflows as they are on main."""
    problems = []
    cache = {}
    for e in entries:
        where = f"{e.repo}/{e.workflow}"
        try:
            text = cache.get(where) or cache.setdefault(where, gh.workflow_text(e.repo, e.workflow))
        except Exception as err:
            problems.append(f"{where}: {err}")
            continue
        if "workflow_dispatch" not in text:
            problems.append(f"{where}: cannot be started with workflow_dispatch")
        for k in e.inputs:
            if not re.search(r"^\s+" + re.escape(k) + r":\s*$", text, re.M):
                problems.append(f"{where}: has no input {k!r}")
        if e.own_times:
            continue
        if not re.search(r"cron:\s*['\"]" + re.escape(e.cron.expr) + r"['\"]", text):
            problems.append(f"{where}: declares no cron {e.cron.expr!r}")
        if not re.search(r"^  guard:\s*$", text, re.M):
            problems.append(f"{where}: has no guard job, so its late scheduled runs repeat the work")
        elif not e.catch_up and "TAKEN_OVER" in text and not re.search(
                r"TAKEN_OVER:\s*\"[^\"]*(?<![^;\"])" + re.escape(e.cron.expr) + r"(?![^;\"])", text):
            problems.append(f"{where}: its guard does not list {e.cron.expr!r} in TAKEN_OVER")
    return problems


# --------------------------------------------------------------------------
# Files on the host
# --------------------------------------------------------------------------

def make_log(path, echo=False):
    """Every line goes to the log file. Failures also go to stderr, so cron
    reports them, and with `echo` (a dry run, by hand) everything is printed."""
    def log(msg, error=False):
        line = f"{iso(dt.datetime.now(dt.timezone.utc))} {msg}"
        with open(path, "a") as f:
            f.write(line + "\n")
        if error:
            print(line, file=sys.stderr)
        elif echo:
            print(line)
    return log


def trim_log(path):
    try:
        if os.path.getsize(path) > LOG_MAX_BYTES:
            with open(path) as f:
                lines = f.readlines()[-LOG_KEEP_LINES:]
            with open(path, "w") as f:
                f.writelines(lines)
    except FileNotFoundError:
        pass


def read_token(path):
    try:
        st = os.stat(path)
    except FileNotFoundError:
        raise SystemExit(f"no token at {path}; see ops/scheduler/README.md in r-observatory/data")
    if st.st_mode & 0o077:
        raise SystemExit(f"{path} is readable by others; chmod 600 it")
    with open(path) as f:
        token = f.read().strip()
    if not token:
        raise SystemExit(f"{path} is empty")
    return token


def load_state(path):
    try:
        with open(path) as f:
            return json.load(f)
    except FileNotFoundError:
        return {}


def save_state(path, state):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(state, f, indent=1, sort_keys=True)
    os.replace(tmp, path)


# --------------------------------------------------------------------------
# Keeping the next run queued
# --------------------------------------------------------------------------

# The origin's cron daemon does not run this account's crontab. On 2026-12-11 a
# line set for every minute never ran, with or without a MAILTO line, while an
# at(1) job in the same account ran on time. So with --chain each run queues the
# next with at, in its own queue.
CHAIN_QUEUE = "s"
CHAIN_MINUTES = 5


def queue_next_run(directory, run=subprocess.run):
    """Queues the next --chain run unless one already waits. Returns a problem,
    or None.

    When atq cannot say, the next run is queued anyway. A second chain merges
    back into one, because the first of the two to run finds the other's job
    waiting and queues none; a chain that is lost stays lost."""
    job = " ".join(shlex.quote(a) for a in [
        sys.executable, os.path.join(HERE, "scheduler.py"), "--chain", "--dir", directory]) + "\n"
    with open(os.path.join(directory, ".chain.lock"), "w") as lock:
        # Two runs at once must not both find nothing queued and queue one each.
        fcntl.flock(lock, fcntl.LOCK_EX)
        waiting = run(["atq", "-q", CHAIN_QUEUE], capture_output=True, text=True)
        if waiting.returncode == 0 and waiting.stdout.strip():
            return None
        done = run(["at", "-q", CHAIN_QUEUE, "now", "+", str(CHAIN_MINUTES), "minutes"],
                   input=job, capture_output=True, text=True)
    if done.returncode != 0:
        return f"at refused the next run: {done.stderr.strip()}"
    return None


def main(argv=None, spawn=subprocess.run):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--chain", action="store_true",
                    help=f"first queue the next run with at, {CHAIN_MINUTES} minutes on")
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--now", help="pretend it is this UTC time, e.g. 2026-12-11T18:30:00Z")
    ap.add_argument("--dir", default=HERE, help="where schedule.txt, token and state live")
    args = ap.parse_args(argv)

    # Before anything that can fail, so a lapsed token or a bad schedule.txt
    # does not end the chain: it carries on once they are put right.
    if args.chain and not args.dry_run and not args.check:
        problem = queue_next_run(args.dir, run=spawn)
        if problem:
            make_log(os.path.join(args.dir, "scheduler.log"))(
                f"CHAIN {problem}; nothing will run this again until it is started by hand",
                error=True)

    schedule = os.path.join(args.dir, "schedule.txt")
    with open(schedule) as f:
        entries = parse_schedule(f.read())
    gh = GitHub(read_token(os.path.join(args.dir, "token")))

    if args.check:
        problems = check(entries, gh)
        for p in problems:
            print(p)
        print(f"{len(entries)} lines, {len(problems)} problems")
        return 1 if problems else 0

    # One pass at a time: a slow API must not let the next cron tick start
    # the same slot again.
    lock = open(os.path.join(args.dir, ".lock"), "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return 0

    now = (dt.datetime.strptime(args.now, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
           if args.now else dt.datetime.now(dt.timezone.utc))
    log_path = os.path.join(args.dir, "scheduler.log")
    trim_log(log_path)
    state_path = os.path.join(args.dir, "state.json")
    state = load_state(state_path)
    failures = run(entries, state, now, gh, make_log(log_path, echo=args.dry_run),
                   dry_run=args.dry_run)
    if not args.dry_run:
        save_state(state_path, state)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
