"""
Advanced stats must reach every player row in a league.

Regression: the API returns at most 1,000 rows per request, and the player rows
were read in one request, so big leagues had about 1,000 rows filled in and the
rest left empty.
"""
import sys
import types

if "app.utils.supabase_queries" not in sys.modules:
    stub = types.ModuleType("app.utils.supabase_queries")
    stub.supabase = None
    sys.modules["app.utils.supabase_queries"] = stub

from app.utils.league_rows import fetch_league_rows  # noqa: E402


class FakeQuery:
    """Behaves like the API: filters, orders, and never returns more than 1,000 rows."""

    def __init__(self, db, rows):
        self.db, self.rows, self.window, self.ordered = db, rows, (0, 999), False

    def select(self, _cols):
        return self

    def eq(self, col, value):
        self.rows = [r for r in self.rows if r[col] == value]
        return self

    def in_(self, col, values):
        self.db.key_batches.append(len(values))
        self.rows = [r for r in self.rows if r[col] in values]
        return self

    def order(self, col):
        self.rows, self.ordered = sorted(self.rows, key=lambda r: r[col]), True
        return self

    def range(self, start, end):
        self.window = (start, end)
        return self

    def execute(self):
        assert self.ordered, "pages need a fixed order"
        start, end = self.window
        return types.SimpleNamespace(data=self.rows[start:end + 1][:1000])


class FakeDb:
    def __init__(self, rows):
        self.rows, self.key_batches = rows, []

    def table(self, _name):
        return FakeQuery(self, list(self.rows))


def rows(n, league="L", per_game=20):
    return [{"id": i, "league_id": league, "game_key": f"g{i // per_game}"} for i in range(n)]


def test_reads_past_the_first_thousand_rows():
    db = FakeDb(rows(4814) + [{"id": 9999, "league_id": "other", "game_key": "g1"}])
    got = fetch_league_rows(db, "player_stats", "L")
    assert [r["id"] for r in got] == list(range(4814))


def test_exact_multiple_of_the_page_size():
    assert len(fetch_league_rows(FakeDb(rows(2000)), "player_stats", "L")) == 2000


def test_only_the_games_asked_for():
    got = fetch_league_rows(FakeDb(rows(3000)), "player_stats", "L", ["g140", None])
    assert {r["game_key"] for r in got} == {"g140"} and len(got) == 20


def test_many_games_are_sent_in_batches():
    db = FakeDb(rows(5000))
    got = fetch_league_rows(db, "player_stats", "L", [f"g{i}" for i in range(250)])
    assert len(got) == 5000 and max(db.key_batches) <= 100


def test_no_games_means_no_rows_not_the_whole_league():
    assert fetch_league_rows(FakeDb(rows(50)), "player_stats", "L", []) == []
