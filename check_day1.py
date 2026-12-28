"""第 1 天的小检查：直接调用 RPC 处理函数，不走网络，不需要选举逻辑。

    python3 /Users/haofu/code/raft-lab-py/check_day1.py
"""
import queue
import unittest

from persister import Persister
from raft.raft import (CANDIDATE, FOLLOWER, LEADER, AppendEntriesArgs, Raft,
                       RequestVoteArgs)


def make(term=0, voted_for=None, role=FOLLOWER):
    rf = Raft([None] * 3, 0, Persister(), queue.Queue())
    rf.kill()                      # 停掉后台线程，只测处理函数
    with rf.mu:
        rf.current_term, rf.voted_for, rf.role = term, voted_for, role
        rf.last_heard = 0.0        # 方便检查计时器有没有被重置
    return rf


class RequestVote(unittest.TestCase):
    def ask(self, rf, term, cand):
        return rf.request_vote(RequestVoteArgs(term=term, candidate_id=cand))

    def test_1_grants_and_resets_timer(self):
        rf = make()
        r = self.ask(rf, 1, 1)
        self.assertTrue(r.vote_granted)
        self.assertEqual((r.term, rf.current_term, rf.voted_for), (1, 1, 1))
        self.assertGreater(rf.last_heard, 0, "投票后要重置选举计时器")

    def test_2_rejects_old_term(self):
        rf = make(term=5)
        r = self.ask(rf, 4, 1)
        self.assertFalse(r.vote_granted)
        self.assertEqual((r.term, rf.current_term), (5, 5))

    def test_3_one_vote_per_term(self):
        rf = make()
        self.assertTrue(self.ask(rf, 1, 1).vote_granted)
        rf.last_heard = 0.0
        self.assertFalse(self.ask(rf, 1, 2).vote_granted)
        self.assertEqual(rf.last_heard, 0, "拒绝投票时不应重置计时器")

    def test_4_same_candidate_can_retry(self):
        rf = make()
        self.assertTrue(self.ask(rf, 1, 1).vote_granted)
        self.assertTrue(self.ask(rf, 1, 1).vote_granted, "回复丢失后候选人会重试")

    def test_5_candidate_zero(self):
        rf = make()
        self.assertTrue(self.ask(rf, 1, 0).vote_granted)
        self.assertFalse(self.ask(rf, 1, 2).vote_granted, "0 号也是合法的候选人")

    def test_6_higher_term_steps_down_and_votes(self):
        rf = make(term=3, voted_for=0, role=LEADER)
        self.assertTrue(self.ask(rf, 4, 2).vote_granted)
        self.assertEqual((rf.role, rf.current_term, rf.voted_for), (FOLLOWER, 4, 2))


class Heartbeat(unittest.TestCase):
    def beat(self, rf, term):
        return rf.append_entries(AppendEntriesArgs(term=term, leader_id=1))

    def test_1_rejects_old_leader(self):
        rf = make(term=5)
        r = self.beat(rf, 4)
        self.assertEqual((r.success, r.term), (False, 5))
        self.assertEqual(rf.last_heard, 0, "过期 leader 的心跳不应重置计时器")

    def test_2_accepts_and_resets_timer(self):
        rf = make(term=1)
        self.assertTrue(self.beat(rf, 1).success)
        self.assertGreater(rf.last_heard, 0)

    def test_3_candidate_yields_but_keeps_vote(self):
        rf = make(term=2, voted_for=0, role=CANDIDATE)
        self.assertTrue(self.beat(rf, 2).success)
        self.assertEqual(rf.role, FOLLOWER)
        self.assertEqual(rf.voted_for, 0, "同一任期内不能清空 voted_for")

    def test_4_higher_term(self):
        rf = make(term=2, voted_for=0, role=LEADER)
        r = self.beat(rf, 7)
        self.assertEqual((r.success, r.term), (True, 7))
        self.assertEqual((rf.role, rf.voted_for), (FOLLOWER, None))


if __name__ == "__main__":
    unittest.main()
