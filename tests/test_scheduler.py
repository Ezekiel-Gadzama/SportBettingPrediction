import unittest

from sportbetting.arbitrage.scheduler import TimedOpportunity, schedule_max_profit


def _opp(
    opp_id: int,
    *,
    appear: float,
    duration: float,
    lock_start: float,
    settle: float,
    profit: float,
    match: str = "m1",
) -> TimedOpportunity:
    return TimedOpportunity(
        opp_id=opp_id,
        detected_at=lock_start,
        end_at=settle,
        profit_pct=profit,
        books=frozenset({"a", "b"}),
        sr_match_id=match,
        market_type="1x2",
        board_key="1x2",
        found_at=appear,
        duration_sec=duration,
    )


class TakeableScheduleTests(unittest.TestCase):
    def test_later_live_arb_after_settle_is_taken(self):
        first = _opp(1, appear=0, duration=30, lock_start=0, settle=100, profit=5, match="a")
        later = _opp(2, appear=110, duration=20, lock_start=110, settle=200, profit=4, match="b")
        total, chosen = schedule_max_profit([first, later])
        self.assertEqual({o.opp_id for o in chosen}, {1, 2})
        self.assertAlmostEqual(total, 9.0)

    def test_quote_that_vanished_during_lock_is_missed(self):
        live = _opp(1, appear=0, duration=30, lock_start=0, settle=100, profit=5, match="a")
        missed = _opp(
            2, appear=40, duration=20, lock_start=200, settle=300, profit=9, match="b",
        )
        total, chosen = schedule_max_profit([live, missed])
        self.assertEqual([o.opp_id for o in chosen], [2])
        self.assertAlmostEqual(total, 9.0)

    def test_prematch_gap_before_kickoff_can_take_another_arb(self):
        prematch = _opp(
            1, appear=0, duration=30, lock_start=1000, settle=2000, profit=5, match="a",
        )
        live = _opp(
            2, appear=100, duration=20, lock_start=100, settle=200, profit=4, match="b",
        )
        total, chosen = schedule_max_profit([prematch, live])
        self.assertEqual({o.opp_id for o in chosen}, {1, 2})
        self.assertAlmostEqual(total, 9.0)

    def test_prematch_quote_during_another_lock_is_missed(self):
        early = _opp(
            1, appear=0, duration=30, lock_start=100, settle=400, profit=5, match="a",
        )
        during_lock = _opp(
            2, appear=150, duration=20, lock_start=500, settle=800, profit=8, match="b",
        )
        total, chosen = schedule_max_profit([early, during_lock])
        self.assertEqual([o.opp_id for o in chosen], [2])
        self.assertAlmostEqual(total, 8.0)

    def test_still_showing_at_free_time_can_be_taken(self):
        first = _opp(1, appear=0, duration=20, lock_start=0, settle=100, profit=3, match="a")
        long_quote = _opp(
            2, appear=50, duration=80, lock_start=50, settle=180, profit=6, match="b",
        )
        # Locks overlap, so they cannot both be taken. The long quote is still
        # showing when the first lock ends, but capital is not free until then
        # and the second lock started earlier.
        total, chosen = schedule_max_profit([first, long_quote])
        self.assertEqual([o.opp_id for o in chosen], [2])
        self.assertAlmostEqual(total, 6.0)

        waiting = _opp(
            3, appear=90, duration=30, lock_start=110, settle=200, profit=7, match="c",
        )
        total, chosen = schedule_max_profit([first, waiting])
        self.assertEqual({o.opp_id for o in chosen}, {1, 3})
        self.assertAlmostEqual(total, 10.0)

    def test_same_match_second_arb_needs_settle_and_quote(self):
        first_half = _opp(
            1, appear=0, duration=20, lock_start=0, settle=50, profit=4, match="same",
        )
        full_still_up = _opp(
            2, appear=40, duration=30, lock_start=50, settle=120, profit=5, match="same",
        )
        total, chosen = schedule_max_profit([first_half, full_still_up])
        self.assertEqual({o.opp_id for o in chosen}, {1, 2})
        self.assertAlmostEqual(total, 9.0)

        full_gone = _opp(
            3, appear=10, duration=20, lock_start=50, settle=120, profit=5, match="same",
        )
        total, chosen = schedule_max_profit([first_half, full_gone])
        self.assertEqual(len(chosen), 1)
        self.assertAlmostEqual(total, 5.0)

    def test_overlapping_locks_remain_forbidden(self):
        a = _opp(1, appear=0, duration=20, lock_start=0, settle=100, profit=5, match="a")
        b = _opp(2, appear=10, duration=20, lock_start=10, settle=110, profit=6, match="b")
        total, chosen = schedule_max_profit([a, b])
        self.assertEqual([o.opp_id for o in chosen], [2])
        self.assertAlmostEqual(total, 6.0)

    def test_settlement_after_full_time_is_dropped(self):
        stale = _opp(
            1, appear=200, duration=30, lock_start=200, settle=200, profit=9, match="a",
        )
        live = _opp(2, appear=0, duration=20, lock_start=0, settle=100, profit=3, match="b")
        total, chosen = schedule_max_profit([stale, live])
        self.assertEqual([o.opp_id for o in chosen], [2])
        self.assertAlmostEqual(total, 3.0)


if __name__ == "__main__":
    unittest.main()
