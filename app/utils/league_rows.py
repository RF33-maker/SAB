"""Read all of a league's stat rows, past the API's 1,000-rows-per-request limit."""

PAGE_SIZE = 1000
# Game keys go in the request URL, so they are sent a few at a time.
KEYS_PER_REQUEST = 100


def fetch_league_rows(db, table, league_id, game_keys=None):
    """
    Every row of `table` for the league, or only those of `game_keys` when given.

    The API returns at most 1,000 rows per request and says nothing about the
    rest, so this pages through them. Rows are ordered by id: without a fixed
    order a row could land on two pages or on none. Errors are left to the
    caller, so a half-read league is never taken for a whole one.
    """
    if game_keys is None:
        chunks = [None]
    else:
        keys = sorted({k for k in game_keys if k})
        chunks = [keys[i:i + KEYS_PER_REQUEST] for i in range(0, len(keys), KEYS_PER_REQUEST)]

    rows = []
    for chunk in chunks:
        offset = 0
        while True:
            query = db.table(table).select("*").eq("league_id", league_id)
            if chunk is not None:
                query = query.in_("game_key", chunk)
            page = query.order("id").range(offset, offset + PAGE_SIZE - 1).execute().data or []
            rows.extend(page)
            if len(page) < PAGE_SIZE:
                break
            offset += PAGE_SIZE
    return rows
