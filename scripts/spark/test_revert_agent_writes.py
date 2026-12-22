# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

"""python3 -m unittest scripts/spark/test_revert_agent_writes.py (no Spark needed)."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from revert_agent_writes import Refused, plan  # noqa: E402

AGENT = {"app-agent"}


def table(*commits):
    """commits oldest first as (id, app); each is the previous one's child, committed at id ms."""
    snaps, parent = {}, None
    for sid, app in commits:
        snaps[sid] = (parent, app, "append", sid)
        parent = sid
    return snaps, parent


class Plan(unittest.TestCase):
    def test_restores_the_commit_before_the_agent_and_reverts_all_of_its_commits(self):
        snaps, cur = table((1, "app-user"), (2, "app-user"), (3, "app-agent"), (4, "app-agent"))
        self.assertEqual(plan(snaps, cur, AGENT, {3, 4}), (2, [4, 3]))

    def test_a_commit_the_events_missed_is_still_reverted(self):
        snaps, cur = table((1, "app-user"), (2, "app-agent"), (3, "app-agent"), (4, "app-agent"))
        self.assertEqual(plan(snaps, cur, AGENT, {2, 4}), (1, [4, 3, 2]))

    def test_a_commit_by_someone_else_after_the_agent_is_never_discarded(self):
        snaps, cur = table((1, "app-user"), (2, "app-agent"), (3, "app-user"))
        with self.assertRaisesRegex(Refused, "not the agent's"):
            plan(snaps, cur, AGENT)

    def test_interleaved_commits_are_refused(self):
        snaps, cur = table((1, "app-user"), (2, "app-agent"), (3, "app-user"), (4, "app-agent"))
        with self.assertRaisesRegex(Refused, "also committed 2"):
            plan(snaps, cur, AGENT)

    def test_a_reported_snapshot_outside_the_agent_commits_is_refused(self):
        snaps, cur = table((1, "app-user"), (2, "app-agent"))
        with self.assertRaisesRegex(Refused, r"reported snapshots \[1\]"):
            plan(snaps, cur, AGENT, {1, 2})

    def test_reported_commits_already_reverted_do_not_block_a_later_revert(self):
        snaps, cur = table((1, "app-user"), (3, "app-agent"))
        snaps[2] = (1, "app-agent", "append", 2)  # reverted earlier: no longer an ancestor
        self.assertEqual(plan(snaps, cur, AGENT, {2, 3}), (1, [3]))

    def test_a_table_the_agent_created_is_not_rolled_back_to_nothing(self):
        snaps, cur = table((1, "app-agent"))
        with self.assertRaisesRegex(Refused, "has no parent"):
            plan(snaps, cur, AGENT)

    def test_a_reused_app_id_does_not_claim_commits_before_the_agent_started(self):
        snaps, cur = table((1, "app-user"), (2, "app-agent"), (3, "app-agent"))
        self.assertEqual(plan(snaps, cur, AGENT, since=3), (2, [3]))

    def test_an_expired_restore_point_is_refused(self):
        snaps, cur = table((1, "app-user"), (2, "app-agent"))
        del snaps[1]
        with self.assertRaisesRegex(Refused, "expired"):
            plan(snaps, cur, AGENT)

    def test_an_empty_table_is_refused(self):
        with self.assertRaisesRegex(Refused, "no snapshot"):
            plan({}, None, AGENT)


if __name__ == "__main__":
    unittest.main()
