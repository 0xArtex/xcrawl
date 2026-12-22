# How xcrawl works

Every X account in the pool has one of four roles:

- **tracker**: a burner of the live tracker. It follows the tracked accounts with the bell on and keeps X lists of
  them, and its reads of those feeds are what turn a new post into an alert. Two per proxy by default.
- **follows**: polls the following counters of the watched accounts for the following tracker (below).
- **batch**: answers `GET /profiles/by_ids` and `/profiles/by_names` (100 profiles a request), beside the follows
  accounts, and nothing else. Optional.
- **lookup**: answers the API's reads (profiles, timelines, posts, searches), paced like a person. One per proxy by
  default.

The X transport is [twscrape](https://github.com/vladkens/twscrape) (MIT), pinned: it handles per-endpoint rate-limit
locks, ban detection, `x-client-transaction-id` and a Chrome TLS fingerprint (curl_cffi). Its telemetry is switched
off in `config.py`. `twpatch.py` fixes its parser where 0.20.1 drops posts (a bot's "Automated by" label) and caps its
parse-error dumps, which filled `/tmp` on 2026-10-17 (`XCRAWL_PARSE_DUMPS_PER_HOUR`, default 10).

Every setting named here is an environment variable; `docs/SETTINGS.md` lists them all with their defaults.

## Lookups

The tracker comes first. API lookups (profiles, timelines, posts for the API's callers) only ever use lookup
accounts: with none in the pool they wait as 503s instead of borrowing the tracker's burners. The tracker's own reads
(resolving a handle it is asked to track) go straight to a free burner, unpaced and never queued behind the API's
lookups.

twscrape gives every request to the alphabetically first free account, so one account made almost every lookup.
`xcrawl/lookup.py` picks the account instead. Each lookup account has its own human day:

| Setting | Default | What |
|---|---|---|
| `XCRAWL_LOOKUP_SLEEP_H` | `6-8` | hours it sleeps a day, around a bedtime of its own (moves up to 1.5 h a day) |
| `XCRAWL_LOOKUP_HOURLY` | `15-40` | requests it may make in an hour, drawn per hour |
| `XCRAWL_LOOKUP_QUIET` | `0.15` | share of hours with three requests at most |
| `XCRAWL_LOOKUP_BURST` / `_BREAK` | `0.2` / `0.03` | share of gaps that are a quick follow-up (1.5-6 s) / a 5-20 min break |
| `XCRAWL_LOOKUP_FILL` | `0.85` | an hour uses about this share of its budget |
| `XCRAWL_LOOKUP_FALLBACK` | `0` | `1` lends the burners to API lookups while the pool has no lookup account |

Over a whole day that is ~9-10 lookups per account-hour on average. When no account is free, a lookup waits up to
20 s, then gets a 503 whose `Retry-After` says when the next one frees up; it is never answered as "not found" or
"no posts".

## Saved media

`xcrawl/media.py` saves the pictures and videos of every stored post (its own, and its quoted or retweeted post's)
under `XCRAWL_MEDIA` (default `data/media`), as `<last two digits of the post id>/<post id>/<name>`; the post's media
dicts then carry `local` links served by `GET /media/...`. Files come from X's public CDN (`pbs.twimg.com`,
`video.twimg.com` only) without any X account, cookie or pool proxy, on `XCRAWL_MEDIA_WORKERS` (3) tasks that the
tracker never waits on; one file is capped at `XCRAWL_MEDIA_MAX_MB` (300) and 8 MB/s (curl hands each chunk to the
event loop the tracker runs on), a failure is tried `XCRAWL_MEDIA_TRIES` (4) times, downloads wait while the disk
`XCRAWL_MEDIA` is really on (a symlinked folder: its target's) has under `XCRAWL_MEDIA_MIN_FREE_GB` (10) free or
cannot be read (a disk not mounted), and `XCRAWL_MEDIA_ON=0` turns it off. A post the older-posts pull stored keeps
its pictures and each video's thumb but not the video's file (`XCRAWL_MEDIA_HISTORY_VIDEOS=1` keeps those too). Posts
stored before it existed are queued with `POST /media/backfill?limit=` (owner), oldest first, behind new posts.

It saves the post author's avatar too, so it outlives a suspension: from `pbs.twimg.com` only, at 400x400 (the
`_normal` link's big size), as `avatars/<last two digits of the account id>/<account id>/<16 hex digits of the link's
sha256>.<ext>`, served by `GET /media/avatar/{author_id}/{name}`; the post's `author` then carries `avatar_local`
next to X's `avatar`. One download per account and link (table `avatars`): later posts reuse the file, a changed
avatar is a new file beside the old one, and X's default avatar (`abs.twimg.com`) is nothing to save. The backfill
takes posts whose avatar was never tried as well.

## Older posts

The live tracker records an account's posts from the moment it is added. `xcrawl/history.py` also reads each tracked
account's own timeline backwards (X's `UserTweets`, the read the `timeline` feed makes, a page of about 20 posts at a
time with X's cursor) and stores what it finds like a live post (same shape, detection, `author_id`, media and
avatar), so a post with a contract address made before we tracked the account is on record even if X suspends the
account later. Such a post says `"via": "history"`. Nothing about it goes out on `/stream`, its sightings are feed
`history`, and `/health`'s lag and per-feed numbers leave it out.

An account added with its posts lane on (`POST /tracked`, or a `PATCH` that turns posts on) is queued first in line;
at start every tracked account with posts on and no pull yet is queued behind those, the one added first first. A
pull stops at the end of X's timeline, after `XCRAWL_HISTORY_PAGES` pages, or at a page whose posts are older than
`XCRAWL_HISTORY_DAYS` (judged by the page's median post with the pinned post left out, so one old post does not stop
it); that page is still stored. A restart goes on from the stored cursor. An untracked account's pull stops (`off`)
and its row stays.

The live tracker comes first. One page at a time, at most one every `XCRAWL_HISTORY_GAP_S` across the whole pool, on
the tracker login with the most `UserTweets` left in X's 15-minute window, never one with under half of it left, busy
or paused on the timeline feed, failing, or back from a loss. Nothing at all while follows or list changes are on hold
after a lost burner, while any burner is failing, or with fewer than two healthy burners. A post under five minutes
old is left to the live feeds (stored here first, it would never be alerted). A 429 pauses that login's timeline feed
and the pull until X's reset. A refused session (401, 403, 32, 64, 326) never retires a login from here: the pull
leaves that login out of its own reads for 6 h, logs one warning and waits 15 min; retiring is left to the live
feeds' own reads. Any other error (an X error body with no post, an answer with no timeline) waits 1 min, doubling up
to 30 min, and keeps the cursor; only a clean answer with no post of the account ends a pull, and a pull whose page
failed five times in a row stops (`done`, why `error`) so the queue moves on. Its reads move none of the live
counters (`blind_s`, `burners_failing`, `read_every_ms`) and never ask the suspension check. Never the lookup pool,
search or a paid API.

| Setting | Default | What |
|---|---|---|
| `XCRAWL_HISTORY_ON` | `1` | `0` turns it off: nothing is queued at start and nothing is read; the routes still answer |
| `XCRAWL_HISTORY_PAGES` | `40` | pages one pull reads at most (about 800 posts) |
| `XCRAWL_HISTORY_DAYS` | `365` | a pull stops at a page older than this |
| `XCRAWL_HISTORY_GAP_S` | `30` | the least time between two pages, the whole pool together |

What it covers: replies are not pulled. `UserTweets` is an account's posts and reposts (a repost is stored as the
account's post, kind `retweet`, with the original inside) and the replies in a thread of its own; its replies to
others are not in it. X decides how far back a timeline goes. An account suspended or deleted before its pull has no
timeline to read (`gone`, why `no timeline`).

`GET /history` lists every pull, untracked accounts' too: `{id, handle, status (queued | running | done | gone |
off), pages, posts_new, oldest_ms, why (end | pages | age | error | no timeline | untracked), at_ms}`, the running one
first, then the queue in order. `POST /history/{handle}` (owner) pulls one again from its newest post, first in line.
`/health` → `history`: `{on, queued, running, done, gone, pages_last_hour, posts_new_total, paused}` (`running` is a
handle, `paused` why no page is read now, or null).

## The following tracker

`xcrawl/follows.py` alerts when a watched account starts following someone. X sends no notification for that, so it
polls, cheaply: one `UsersByRestIds` read (`engine.users_by_ids`, `XCRAWL_BATCH_MAX` 100 profiles) returns the
following counters of the whole watch list, and only a counter that moved earns a read of that account's Following
page; the ids there never seen before are the new follows, stored (`follow_events`, `GET /follows`) and sent on
`/stream` as `{"type": "follow"}`. Every `XCRAWL_FOLLOWS_SWEEP_S` (3600) an account gets a page read anyway, for a
follow and an unfollow that cancelled out between two counter reads. The first page read of an account is its
baseline: nothing on it is news.

Accounts for it go in role `follows` (`import ... --role follows`, `role follows <names>`): any free one at random,
unpaced, never a lookup account and never a burner. Each may spend `XCRAWL_FOLLOWS_READS_PER_HOUR` (240), so the tick
between batch reads is 3600 / (accounts x that): three accounts check a 100-account list every 5 s, twelve every
1.25 s; a new follow shows within a tick plus one page read (~1-2 s). With no follows account the tracker idles;
`XCRAWL_FOLLOWS_ON_BURNERS=1` lends it the live tracker's burners instead. `/health` → `follows` shows accounts,
watched, tick, reads.

A tracked account has two lanes, `posts` (the live tracker) and `follows`, set on `POST /tracked`
(`{"handles": [...], "posts": true, "follows": false}`) or `PATCH /tracked/{handle}`; the burners only follow and list
the `posts` rows.

## How the tracker is fast

Tracked accounts sit on an X list and the list's latest timeline is polled, so one request covers every tracked
account. Workers poll at staggered offsets and each request goes to a different pool account. Each post stores
`seen_ms - created_ms` (created time is exact, from the snowflake id), so `/health` reports the real lag.
