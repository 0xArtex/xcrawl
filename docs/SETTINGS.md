# Settings

Every setting is an environment variable read once at start (`xcrawl/config.py`, and `xcrawl/twpatch.py` for the
parse dumps). Set them in the environment the server runs with, and in the shell you run `python -m xcrawl ...`
commands from, so both use the same data folder.

How values are read:

- Numbers are plain (`30`, `0.2`). Names ending in `_H` are hours, `_S` seconds, `_MB` / `_GB` sizes.
- A range is two numbers with a dash (`15-40`); a value that does not parse falls back to the default.
- Switches: `XCRAWL_READ_ONLY` and `XCRAWL_MEDIA_HISTORY_VIDEOS` are on with `1`, `true`, `yes` or `on`;
  `XCRAWL_HISTORY_ON` and `XCRAWL_MEDIA_ON` are off with `0`, `false`, `no` or `off`; `XCRAWL_LOOKUP_FALLBACK` and
  `XCRAWL_FOLLOWS_ON_BURNERS` are on only with exactly `1`.

## Server and storage

| Variable | Default | What it does |
|---|---|---|
| `XCRAWL_DATA` | `data` in the folder xcrawl runs in | where the databases live: `accounts.db` (twscrape's pool), `xcrawl.db` (tracked accounts, posts, keys), `ops.json` |
| `XCRAWL_HOST` | `127.0.0.1` | address the API listens on |
| `XCRAWL_PORT` | `8788` | port the API listens on |
| `XCRAWL_TOKEN` | empty | the owner's token: a credential with every right, sent like a key; empty means there is none and only keys work |
| `XCRAWL_TRUST_PROXY` | `127.0.0.1` | proxies whose `X-Forwarded-For` is trusted for the client address (uvicorn `forwarded_allow_ips`), used by the bad-key lockout |
| `XCRAWL_PROFILE_TTL` | `21600` (6 h) | seconds a stored profile answers `/profile` and `/twitter/user/info` before X is read again |
| `XCRAWL_PARSE_DUMPS_PER_HOUR` | `10` | most twscrape parse-error dumps written in an hour, all kinds together |

## API keys and pages

| Variable | Default | What it does |
|---|---|---|
| `XCRAWL_KEY_QUOTA` | `300` | daily reads of a new agent key, unless `keys add --quota` says otherwise |
| `XCRAWL_AGENT_HOURLY` | `120` | reads an hour all agent keys together may make; `0` is no cap |
| `XCRAWL_AGENT_RESERVE` | `3` | an agent read is refused (503) when this many free lookup accounts or fewer are left |
| `XCRAWL_PAGE_MAX` | `100` | largest `pageSize` a client may ask of a follower or following list |
| `XCRAWL_BATCH_MAX` | `100` | profiles one `UsersByRestIds` read may carry (`/twitter/user/batch_info_by_ids`, the following tracker's batches) |

## Lookups

How each lookup account paces the API's reads (`xcrawl/lookup.py`, `docs/HOW-IT-WORKS.md`).

| Variable | Default | What it does |
|---|---|---|
| `XCRAWL_LOOKUP_HOURLY` | `15-40` | requests one account may make in an hour, drawn for each hour |
| `XCRAWL_LOOKUP_SLEEP_H` | `6-8` | hours each account sleeps a day, around a bedtime of its own |
| `XCRAWL_LOOKUP_QUIET` | `0.15` | share of account-hours with three requests at most |
| `XCRAWL_LOOKUP_BURST` | `0.2` | share of gaps that are a quick follow-up (1.5-6 s) |
| `XCRAWL_LOOKUP_BREAK` | `0.03` | share of gaps that are a 5-20 min break |
| `XCRAWL_LOOKUP_FILL` | `0.85` | share of its hourly budget an account uses, about |
| `XCRAWL_LOOKUP_FALLBACK` | `0` | `1` lends the tracker's burners to API lookups while the pool has never had a lookup account |

## Live tracker: reading

| Variable | Default | What it does |
|---|---|---|
| `XCRAWL_BELL_REPLICAS` | `5` | burners that follow each tracked account with the bell on |
| `XCRAWL_MIN_POLL_STEP` | `0.15` | least seconds between two reads of one feed across all burners |
| `XCRAWL_BELL_UTIL` | `0.8` | share of X's per-account limit the bell feed (the main one) may use |
| `XCRAWL_FOLLOWING_UTIL` | `0.2` | share the Following timeline feed may use (a backup) |
| `XCRAWL_LIST_UTIL` | `0.2` | share the list feed may use (a backup) |
| `XCRAWL_TIMELINE_UTIL` | `0.5` | share the direct timeline reads may use (tracked accounts on no list and no bell; idle while there are none) |
| `XCRAWL_TIMELINE_GONE_H` | `6` | hours before a tracked account X has no timeline for is asked again |
| `XCRAWL_READ_ONLY` | off | the burners only read: no follow, unfollow, bell change, list change or new list until it is taken out and the server restarted |

## Live tracker: follows, lists and losses

| Variable | Default | What it does |
|---|---|---|
| `XCRAWL_FOLLOWS_PER_DAY` | `50` | follows one burner may make in a day |
| `XCRAWL_FOLLOW_GAP_MIN` | `90` | least seconds between two follow actions of one burner (drawn between MIN and MAX) |
| `XCRAWL_FOLLOW_GAP_MAX` | `150` | most seconds between them |
| `XCRAWL_FOLLOWS_POOL_HOURLY` | `20` | follow and unfollow actions the whole pool may make in an hour |
| `XCRAWL_FOLLOWS_BURNER_HOURLY` | `6` | follow and unfollow actions one burner may make in an hour |
| `XCRAWL_LOSS_HOLD_H` | `6` | hours every follow stops after X locks or logs out a burner |
| `XCRAWL_LOSS_TRIP` | `2` | lost burners within `XCRAWL_LOSS_WINDOW_H` that stop follows until that long after the last one |
| `XCRAWL_LOSS_WINDOW_H` | `24` | the window for `XCRAWL_LOSS_TRIP` |
| `XCRAWL_LIST_HOLD_H` | `6` | hours no burner changes a list after a burner is lost |
| `XCRAWL_LIST_WRITE_GAP_MIN` | `20` | least seconds between two list changes in the whole pool (drawn between MIN and MAX) |
| `XCRAWL_LIST_WRITE_GAP_MAX` | `60` | most seconds between them |
| `XCRAWL_RETURN_QUIET_H` | `24` | hours a burner that was lost and is back only reads (no list changes, no follows) |
| `XCRAWL_SUSPECT_AFTER` | `3` | failed reads in a row before the tracker checks whether X suspended the burner |
| `XCRAWL_SUSPECT_GAP_S` | `600` | least seconds between two such checks of one burner; doubles while the burner turns out live |
| `XCRAWL_SUSPECT_GAP_MAX_H` | `6` | the most that wait doubles to, in hours |

`python -m xcrawl follows resume` ends a follow hold and a list hold early; the hourly caps stay.

## Older posts

| Variable | Default | What it does |
|---|---|---|
| `XCRAWL_HISTORY_ON` | on | off: nothing is queued at start and nothing is read; the routes still answer |
| `XCRAWL_HISTORY_PAGES` | `40` | pages one pull reads at most (about 800 posts) |
| `XCRAWL_HISTORY_DAYS` | `365` | a pull stops at a page whose posts are older than this |
| `XCRAWL_HISTORY_GAP_S` | `30` | least seconds between two pages, the whole pool together |

## Following tracker

| Variable | Default | What it does |
|---|---|---|
| `XCRAWL_FOLLOWS_READS_PER_HOUR` | `240` | reads each `follows` account may make in an hour; the tick is 3600 / (accounts x this) |
| `XCRAWL_FOLLOWS_MIN_TICK_S` | `1` | the shortest tick between two batch reads of the counters |
| `XCRAWL_FOLLOWS_SWEEP_S` | `3600` | seconds after which a watched account's Following page is read anyway |
| `XCRAWL_FOLLOWS_PAGE` | `100` | size asked of a Following page |
| `XCRAWL_FOLLOWS_ON_BURNERS` | `0` | `1` lends the live tracker's burners to it while there is no `follows` account |
| `XCRAWL_BY_IDS_GAP_S` | `15` | least seconds between two `GET /profiles/by_ids` or `/profiles/by_names` reads, which go through the `follows` and `batch` accounts |

## Saved media

| Variable | Default | What it does |
|---|---|---|
| `XCRAWL_MEDIA` | `media` under `XCRAWL_DATA` | the folder pictures, videos and avatars are saved in; may be a symlink to another disk |
| `XCRAWL_MEDIA_ON` | on | off: nothing is downloaded |
| `XCRAWL_MEDIA_WORKERS` | `3` | download workers, each saving one post's files at a time (8 MB/s a file) |
| `XCRAWL_MEDIA_MAX_MB` | `300` | largest file saved; a bigger one is deleted and not tried again |
| `XCRAWL_MEDIA_TRIES` | `4` | tries in all for a failed download (a 403, 404 or 410 is final at once) |
| `XCRAWL_MEDIA_HISTORY_VIDEOS` | off | on: posts the older-posts pull stored keep their videos' files too, not only pictures and thumbs |
| `XCRAWL_MEDIA_MIN_FREE_GB` | `10` | downloads wait while the disk under `XCRAWL_MEDIA` has less free than this |

## Set for twscrape and FastAPI

`xcrawl/config.py` also sets these before twscrape is imported, unless they are already set: `TWS_TELEMETRY=0` and
`DO_NOT_TRACK=1` (no usage events), `OTEL_SDK_DISABLED=true` (no OpenTelemetry export), `TWS_HTTP_BACKEND=curl`
(Chrome's TLS fingerprint).
