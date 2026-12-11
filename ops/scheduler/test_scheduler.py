"""Tests for scheduler.py. Run with: python3 -m unittest discover -s ops/scheduler"""

import datetime as dt
import os
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import scheduler as s  # noqa: E402

UTC = dt.timezone.utc


def at(text):
    return dt.datetime.strptime(text, "%Y-%m-%dT%H:%M").replace(tzinfo=UTC)


class FakeGitHub:
    """Records dispatches; answers run counts from a list of (workflow, event,
    status, created) runs."""

    def __init__(self, runs=(), dispatch_ok=True, fail_listing=False, texts=None):
        self.runs = list(runs)
        self.dispatch_ok = dispatch_ok
        self.fail_listing = fail_listing
        self.texts = texts or {}
        self.dispatched = []

    def runs_since(self, repo, workflow, since, event=None, status=None):
        if self.fail_listing:
            raise RuntimeError("listing runs answered HTTP 502")
        return sum(1 for (r, w, ev, st, created) in self.runs
                   if r == repo and w == workflow and created >= since
                   and (event is None or ev == event) and (status is None or st == status))

    def dispatch(self, repo, workflow, inputs):
        if not self.dispatch_ok:
            return False, "HTTP 422: Unexpected inputs provided"
        self.dispatched.append((repo, workflow, dict(inputs)))
        return True, ""

    def workflow_text(self, repo, workflow):
        return self.texts[f"{repo}/{workflow}"]


def quiet(*_args, **_kw):
    pass


class CronTest(unittest.TestCase):
    def test_fields(self):
        self.assertEqual(s.parse_field("*", 0, 5), set(range(6)))
        self.assertEqual(s.parse_field("4,10,16", 0, 23), {4, 10, 16})
        self.assertEqual(s.parse_field("*/6", 0, 23), {0, 6, 12, 18})
        self.assertEqual(s.parse_field("18-23", 0, 23), set(range(18, 24)))
        self.assertEqual(s.parse_field("5/15", 0, 59), {5, 20, 35, 50})
        for bad in ("24", "5-3", "*/0", "x"):
            with self.assertRaises(ValueError):
                s.parse_field(bad, 0, 23)

    def test_sunday_is_0_and_7(self):
        sunday = at("2026-12-13T07:00")
        self.assertTrue(s.Cron("0 7 * * 0").matches(sunday))
        self.assertTrue(s.Cron("0 7 * * 7").matches(sunday))
        self.assertFalse(s.Cron("0 7 * * 1").matches(sunday))

    def test_restricted_day_fields_either_matches(self):
        # As in cron: the 3rd of the month OR any Monday.
        c = s.Cron("41 3 3 * 1")
        self.assertTrue(c.matches(at("2026-12-03T03:41")))   # a Thursday, the 3rd
        self.assertTrue(c.matches(at("2026-12-07T03:41")))   # a Monday
        self.assertFalse(c.matches(at("2026-12-08T03:41")))

    def test_latest_slot_within_lookback(self):
        c = s.Cron("0 7 * * *")
        self.assertEqual(c.latest(at("2026-12-11T07:04")), at("2026-12-11T07:00"))
        self.assertEqual(c.latest(at("2026-12-11T08:29")), at("2026-12-11T07:00"))
        self.assertIsNone(c.latest(at("2026-12-11T08:31")))
        self.assertIsNone(c.latest(at("2026-12-11T06:59")))


class ScheduleFileTest(unittest.TestCase):
    def test_the_real_schedule_parses(self):
        with open(os.path.join(os.path.dirname(__file__), "schedule.txt")) as f:
            entries = s.parse_schedule(f.read())
        keys = [e.key for e in entries]
        self.assertEqual(len(keys), len(set(keys)), "no line is listed twice")
        merge = [e for e in entries if e.workflow == "merge.yml"]
        self.assertEqual(len(merge), 1)
        # The merge's runs must leave readiness in charge. A dispatch that
        # forced it would publish, and deploy, every hour of the evening.
        self.assertEqual(merge[0].inputs, {"ignore_readiness": "false"})
        self.assertTrue(merge[0].own_times)

    def test_inputs_and_flags(self):
        (e,) = s.parse_schedule("0 4 * * *  cran-code-metrics  update.yml  scheduled=true  catch-up\n")
        self.assertEqual(e.inputs, {"scheduled": "true"})
        self.assertTrue(e.catch_up)
        for bad in ("0 4 * * * repo\n", "0 4 * * * repo update.sh\n", "0 4 * * * repo update.yml oops\n"):
            with self.assertRaises(ValueError):
                s.parse_schedule(bad)


class RunTest(unittest.TestCase):
    def setUp(self):
        self.daily = s.Entry(s.Cron("0 7 * * *"), "cran-downloads", "update.yml", {})

    def test_starts_a_due_slot_once(self):
        gh, state = FakeGitHub(), {}
        self.assertEqual(s.run([self.daily], state, at("2026-12-11T07:02"), gh, quiet), 0)
        self.assertEqual(gh.dispatched, [("cran-downloads", "update.yml", {})])
        self.assertEqual(state[self.daily.key], "2026-12-11T07:00:00Z")
        # The next pass, five minutes on, does not start it again.
        s.run([self.daily], state, at("2026-12-11T07:07"), gh, quiet)
        self.assertEqual(len(gh.dispatched), 1)

    def test_leaves_a_slot_github_started_itself(self):
        # Including a late run for an earlier slot that lands after this one:
        # it does the work now, and its guard lets it, so a dispatch would double it.
        gh = FakeGitHub(runs=[("cran-downloads", "update.yml", "schedule", "in_progress",
                               at("2026-12-11T07:01"))])
        state = {}
        s.run([self.daily], state, at("2026-12-11T07:05"), gh, quiet)
        self.assertEqual(gh.dispatched, [])
        self.assertEqual(state[self.daily.key], "2026-12-11T07:00:00Z")

    def test_a_scheduled_run_from_before_the_slot_does_not_count(self):
        gh = FakeGitHub(runs=[("cran-downloads", "update.yml", "schedule", "success",
                               at("2026-12-10T23:51"))])
        s.run([self.daily], {}, at("2026-12-11T07:05"), gh, quiet)
        self.assertEqual(len(gh.dispatched), 1)

    def test_catch_up_only_when_nothing_succeeded_today(self):
        catch_up = s.Entry(s.Cron("30 11 * * *"), "vcs-signals", "update.yml", {}, catch_up=True)
        done = FakeGitHub(runs=[("vcs-signals", "update.yml", "workflow_dispatch", "success",
                                 at("2026-12-11T06:31"))])
        s.run([catch_up], {}, at("2026-12-11T11:31"), done, quiet)
        self.assertEqual(done.dispatched, [])

        failed = FakeGitHub(runs=[("vcs-signals", "update.yml", "workflow_dispatch", "failure",
                                   at("2026-12-11T06:31"))])
        s.run([catch_up], {}, at("2026-12-11T11:31"), failed, quiet)
        self.assertEqual(len(failed.dispatched), 1)

    def test_a_failed_start_is_retried_on_the_next_pass(self):
        state = {}
        n = s.run([self.daily], state, at("2026-12-11T07:02"), FakeGitHub(dispatch_ok=False), quiet)
        self.assertEqual(n, 1)
        self.assertNotIn(self.daily.key, state)
        gh = FakeGitHub()
        s.run([self.daily], state, at("2026-12-11T07:07"), gh, quiet)
        self.assertEqual(len(gh.dispatched), 1)

    def test_an_unreadable_history_is_retried_not_guessed(self):
        state = {}
        gh = FakeGitHub(fail_listing=True)
        self.assertEqual(s.run([self.daily], state, at("2026-12-11T07:02"), gh, quiet), 1)
        self.assertEqual(gh.dispatched, [])
        self.assertNotIn(self.daily.key, state)

    def test_a_slot_past_the_lookback_is_left_to_github(self):
        gh = FakeGitHub()
        s.run([self.daily], {}, at("2026-12-11T09:00"), gh, quiet)
        self.assertEqual(gh.dispatched, [])

    def test_dry_run_starts_and_records_nothing(self):
        gh, state = FakeGitHub(), {}
        s.run([self.daily], state, at("2026-12-11T07:02"), gh, quiet, dry_run=True)
        self.assertEqual(gh.dispatched, [])
        self.assertEqual(state, {})

    def test_the_merge_runs_hourly_through_its_window(self):
        merge = s.Entry(s.Cron("30 18-23 * * *"), "data", "merge.yml",
                        {"ignore_readiness": "false"}, own_times=True)
        gh, state = FakeGitHub(), {}
        for hhmm in ("17:35", "18:32", "18:37", "19:31", "23:33", "00:31"):
            day = "2026-12-12" if hhmm.startswith("00") else "2026-12-11"
            s.run([merge], state, at(f"{day}T{hhmm}"), gh, quiet)
        self.assertEqual(len(gh.dispatched), 3)   # 18:30, 19:30, 23:30


class CheckTest(unittest.TestCase):
    GUARDED = '''on:
  schedule:
    - cron: "0 7 * * *"
  workflow_dispatch:
    inputs:
      scheduled:
        type: boolean
jobs:
  guard:
    steps:
      - env:
          TAKEN_OVER: "0 7 * * *"
'''

    def test_a_matching_workflow_passes(self):
        e = s.Entry(s.Cron("0 7 * * *"), "cran-downloads", "update.yml", {"scheduled": "true"})
        gh = FakeGitHub(texts={"cran-downloads/update.yml": self.GUARDED})
        self.assertEqual(s.check([e], gh), [])

    def test_drift_is_reported(self):
        e = s.Entry(s.Cron("0 6 * * *"), "cran-downloads", "update.yml", {"force": "true"})
        unguarded = self.GUARDED.replace("  guard:", "  update:")
        gh = FakeGitHub(texts={"cran-downloads/update.yml": unguarded})
        problems = " | ".join(s.check([e], gh))
        self.assertIn("declares no cron '0 6 * * *'", problems)
        self.assertIn("has no input 'force'", problems)
        self.assertIn("has no guard job", problems)

    def test_taken_over_must_list_the_cron_exactly(self):
        # "0 */6 * * *" must not be satisfied by "10 */6 * * *".
        text = self.GUARDED.replace('cron: "0 7 * * *"', 'cron: "0 */6 * * *"').replace(
            'TAKEN_OVER: "0 7 * * *"', 'TAKEN_OVER: "10 */6 * * *"')
        e = s.Entry(s.Cron("0 */6 * * *"), "cran-feed", "update.yml", {})
        problems = s.check([e], FakeGitHub(texts={"cran-feed/update.yml": text}))
        self.assertEqual(len(problems), 1)
        self.assertIn("TAKEN_OVER", problems[0])
        listed = text.replace('TAKEN_OVER: "10 */6 * * *"', 'TAKEN_OVER: "0 3 * * 1;0 */6 * * *"')
        self.assertEqual(s.check([e], FakeGitHub(texts={"cran-feed/update.yml": listed})), [])


class HostFilesTest(unittest.TestCase):
    def test_a_token_others_can_read_is_refused(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "token")
            with open(p, "w") as f:
                f.write("github_pat_x\n")
            os.chmod(p, 0o644)
            with self.assertRaises(SystemExit):
                s.read_token(p)
            os.chmod(p, 0o600)
            self.assertEqual(s.read_token(p), "github_pat_x")
            with self.assertRaises(SystemExit):
                s.read_token(os.path.join(d, "missing"))

    def test_state_round_trips(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "state.json")
            self.assertEqual(s.load_state(p), {})
            s.save_state(p, {"a": "2026-12-11T07:00:00Z"})
            self.assertEqual(s.load_state(p), {"a": "2026-12-11T07:00:00Z"})


class FakeAt:
    """Stands in for subprocess.run on atq and at. `queued` is what atq lists."""

    def __init__(self, queued="", atq_rc=0, at_rc=0):
        self.queued, self.atq_rc, self.at_rc = queued, atq_rc, at_rc
        self.calls = []

    def __call__(self, cmd, input=None, capture_output=False, text=False):
        self.calls.append((cmd, input))
        if cmd[0] == "atq":
            return Done(self.atq_rc, self.queued, "" if self.atq_rc == 0 else "Can't open /var/run/atd.pid")
        if self.at_rc == 0:
            return Done(0, "", "job 7 at Fri Dec 11 17:05:00 2026")
        return Done(self.at_rc, "", "cannot connect to atd")

    def submitted(self):
        return [(cmd, input) for cmd, input in self.calls if cmd[0] == "at"]


class Done:
    def __init__(self, returncode, stdout, stderr):
        self.returncode, self.stdout, self.stderr = returncode, stdout, stderr


class ChainTest(unittest.TestCase):
    def test_queues_the_next_run_when_none_waits(self):
        with tempfile.TemporaryDirectory() as d:
            fake = FakeAt()
            self.assertIsNone(s.queue_next_run(d, run=fake))
            self.assertIn((["atq", "-q", "s"], None), fake.calls)
            [(cmd, job)] = fake.submitted()
            self.assertEqual(cmd, ["at", "-q", "s", "now", "+", "5", "minutes"])
            self.assertIn(os.path.join(s.HERE, "scheduler.py"), job)
            self.assertIn("--chain", job)
            self.assertIn(f"--dir {d}", job)

    def test_adds_none_when_one_already_waits(self):
        with tempfile.TemporaryDirectory() as d:
            fake = FakeAt(queued="31\tFri Dec 11 17:05:00 2026 s dh_np3xyg\n")
            self.assertIsNone(s.queue_next_run(d, run=fake))
            self.assertEqual(fake.submitted(), [])

    def test_queues_anyway_when_atq_cannot_say(self):
        # A second chain merges back into one: the first of the two to run
        # finds the other's job waiting and queues none. A lost chain stays lost.
        with tempfile.TemporaryDirectory() as d:
            fake = FakeAt(atq_rc=1)
            self.assertIsNone(s.queue_next_run(d, run=fake))
            self.assertEqual(len(fake.submitted()), 1)

    def test_a_refused_job_is_reported(self):
        with tempfile.TemporaryDirectory() as d:
            problem = s.queue_next_run(d, run=FakeAt(at_rc=1))
            self.assertIn("cannot connect to atd", problem)

    def test_the_next_run_is_queued_before_the_token_is_read(self):
        # A lapsed or missing token must not end the chain: once a new token is
        # in place, the next run picks up without anyone restarting it.
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "schedule.txt"), "w") as f:
                f.write("0 7 * * *  cran-downloads  update.yml\n")
            fake = FakeAt()
            with self.assertRaises(SystemExit):
                s.main(["--chain", "--dir", d], spawn=fake)
            self.assertEqual(len(fake.submitted()), 1)

    def test_a_chained_run_still_makes_its_pass(self):
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "schedule.txt"), "w") as f:
                f.write("0 7 * * *  cran-downloads  update.yml\n")
            token = os.path.join(d, "token")
            with open(token, "w") as f:
                f.write("github_pat_x\n")
            os.chmod(token, 0o600)
            gh = FakeGitHub()
            with mock.patch.object(s, "GitHub", lambda _token: gh):
                rc = s.main(["--chain", "--dir", d, "--now", "2026-12-11T07:05:00Z"], spawn=FakeAt())
            self.assertEqual(rc, 0)
            self.assertEqual(gh.dispatched, [("cran-downloads", "update.yml", {})])

    def test_without_chain_or_on_a_dry_run_nothing_is_queued(self):
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "schedule.txt"), "w") as f:
                f.write("0 7 * * *  cran-downloads  update.yml\n")
            fake = FakeAt()
            for argv in (["--dir", d], ["--chain", "--dry-run", "--dir", d]):
                with self.assertRaises(SystemExit):
                    s.main(argv, spawn=fake)
            self.assertEqual(fake.calls, [])


if __name__ == "__main__":
    unittest.main()
