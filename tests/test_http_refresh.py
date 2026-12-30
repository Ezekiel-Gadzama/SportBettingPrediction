import unittest
from unittest.mock import Mock, patch

from sportbetting.feeds import betpawa_feed, line_feed


class HttpRefreshTests(unittest.TestCase):
    def test_detail_expires_and_failed_response_is_not_cached(self):
        feed = betpawa_feed.BetPawaOddsFeed()
        response = Mock(status_code=200)
        response.json.return_value = {"markets": [1]}
        failure = Mock(status_code=503)
        with patch.dict(betpawa_feed._CACHE, {"detail": {}}, clear=True), \
             patch.object(betpawa_feed.time, "monotonic", side_effect=[10, 12, 16, 17]), \
             patch.object(betpawa_feed.creq, "get", side_effect=[response, failure, response]) as get:
            self.assertEqual(feed._detail("1"), {"markets": [1]})
            self.assertEqual(feed._detail("1"), {"markets": [1]})
            with self.assertRaises(RuntimeError):
                feed._detail("1")
            self.assertEqual(feed._detail("1"), {"markets": [1]})
            self.assertEqual(get.call_count, 3)

    def test_line_miss_can_be_retried_after_expiry(self):
        with patch.dict(line_feed._GAME_ID_CACHE, {}, clear=True), \
             patch.dict(line_feed._GAME_ID_NEG_AT, {}, clear=True), \
             patch.dict(line_feed._GAME_ID_PATH, {}, clear=True), \
             patch.object(line_feed.time, "time", side_effect=[10, 400]), \
             patch.object(line_feed, "_resolve_on_origin", side_effect=[None] * 4 + [("123", "/match")]):
            self.assertIsNone(line_feed.resolve_game_id("Home", "Away"))
            self.assertEqual(line_feed.resolve_game_id("Home", "Away"), "123")


if __name__ == "__main__":
    unittest.main()
