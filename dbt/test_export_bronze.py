import tempfile
import unittest

from export_bronze import LifecycleTracker, build_rows, run_dates


class ExportBronzeTest(unittest.TestCase):
    def test_titles_follow_the_listing_at_each_run(self):
        job = {"source": "board", "company": "Example", "external_id": "1", "location": "Remote"}
        old, new = "Data Engineer", "Senior Data Engineer"
        runs = []
        with tempfile.TemporaryDirectory() as tmp:
            tracker = LifecycleTracker(tmp)
            for day, title in zip(run_dates(5), [old, new, None, None, None]):
                listings = [{"title": title, **job}] if title else []
                run = (day, {"board": listings}, {"board": True})
                tracker.observe_run(*run)
                runs.append(run)

        events, _, _, state = build_rows(tracker, runs)
        self.assertEqual(
            [(e["event_type"], e["title"]) for e in events],
            [("JOB_OPENED", old), ("JOB_UPDATED", new), ("JOB_MISSING", new), ("JOB_CLOSED", new)],
        )
        self.assertEqual(state[0]["title"], new)
