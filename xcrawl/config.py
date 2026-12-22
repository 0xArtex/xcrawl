import os

# must be set before twscrape is imported: it batches usage events to PostHog otherwise
os.environ.setdefault("TWS_TELEMETRY", "0")
os.environ.setdefault("DO_NOT_TRACK", "1")
# FastAPI ships OpenTelemetry auto-export; it only sends when an OTLP endpoint is set, and none is.
# Off anyway, so a stray OTEL_* variable on the server can never ship request data anywhere.
os.environ.setdefault("OTEL_SDK_DISABLED", "true")
# Chrome TLS fingerprint instead of a Python one
os.environ.setdefault("TWS_HTTP_BACKEND", "curl")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.environ.get("XCRAWL_DATA", os.path.join(ROOT, "data"))
os.makedirs(DATA, exist_ok=True)

ACCOUNTS_DB = os.path.join(DATA, "accounts.db")  # twscrape's own pool state
STORE_DB = os.path.join(DATA, "xcrawl.db")       # tracked accounts, posts, profiles

HOST = os.environ.get("XCRAWL_HOST", "127.0.0.1")
PORT = int(os.environ.get("XCRAWL_PORT", "8788"))
TOKEN = os.environ.get("XCRAWL_TOKEN", "")      # bearer token every caller must send

# floor on the gap between two list polls across all accounts; the real gap comes from X's
# rate-limit headers divided by the number of accounts
MIN_POLL_STEP_S = float(os.environ.get("XCRAWL_MIN_POLL_STEP", "0.15"))
# each tracked account is followed (with notifications on) by this many burners. A bell read is
# limited per burner and returns everyone it follows, so more watchers per account = more frequent
# reads of that account: 10 burners at 5 -> one read covering any account every ~1.25s.
BELL_REPLICAS = int(os.environ.get("XCRAWL_BELL_REPLICAS", "5"))
# safety caps per burner
FOLLOWS_PER_DAY = int(os.environ.get("XCRAWL_FOLLOWS_PER_DAY", "50"))
FOLLOW_GAP_S = (float(os.environ.get("XCRAWL_FOLLOW_GAP_MIN", "90")), float(os.environ.get("XCRAWL_FOLLOW_GAP_MAX", "150")))
# the pool's brake on follows and unfollows (poller.py loss_hold, pace_wait). The caps above are per burner, so a
# lost burner used to start every other burner re-following its accounts at once: on 2026-11-18 X locked one burner,
# the other nine made 101 follows in 35 minutes (the pool's usual day is 5-35) and X locked all of them.
#   a burner X locks or logs out stops every follow for LOSS_HOLD_H hours; LOSS_TRIP of them inside LOSS_WINDOW_H stop
#   follows until LOSS_WINDOW_H after the last one (`python -m xcrawl follows resume` ends a hold early)
#   at any time the whole pool makes at most FOLLOWS_POOL_HOURLY actions an hour and one burner FOLLOWS_BURNER_HOURLY
FOLLOWS_POOL_HOURLY = int(os.environ.get("XCRAWL_FOLLOWS_POOL_HOURLY", "20"))
FOLLOWS_BURNER_HOURLY = int(os.environ.get("XCRAWL_FOLLOWS_BURNER_HOURLY", "6"))
LOSS_HOLD_S = float(os.environ.get("XCRAWL_LOSS_HOLD_H", "6")) * 3600
LOSS_TRIP = int(os.environ.get("XCRAWL_LOSS_TRIP", "2"))
LOSS_WINDOW_S = float(os.environ.get("XCRAWL_LOSS_WINDOW_H", "24")) * 3600
# a burner X has suspended still logs in (its home feed, list details and settings answer 200), so no 64 or 326 retires
# it: on 2026-11-18 four suspended burners failed their list and users/lookup reads (http 404) for four days while they
# counted as live (poller.py Tracker.suspect). After SUSPECT_AFTER failed reads in a row, or at once on a 404 from
# users/lookup, the tracker reads the burner's public profile through the lookup pool and retires it if X says suspended.
# A check that finds it live doubles the wait before the next one, from SUSPECT_GAP_S up to SUSPECT_GAP_MAX_H: a dead
# proxy fails every read too, and must not spend the lookup pool. The wait goes back to SUSPECT_GAP_S only once no check
# was needed for SUSPECT_GAP_MAX_H, not on every good read
SUSPECT_AFTER = int(os.environ.get("XCRAWL_SUSPECT_AFTER", "3"))
SUSPECT_GAP_S = float(os.environ.get("XCRAWL_SUSPECT_GAP_S", "600"))
SUSPECT_GAP_MAX_S = float(os.environ.get("XCRAWL_SUSPECT_GAP_MAX_H", "6")) * 3600
# a burner's follow state (users/lookup, poller.py read_x_state) that failed to read is asked again after a minute, then
# after twice the last wait, up to STATE_RETRY_MAX_S; one good read starts it over. It was asked every minute before
STATE_RETRY_MAX_S = float(os.environ.get("XCRAWL_STATE_RETRY_MAX_S", "1800"))
# a list add or remove is a write like a follow. A burner that was lost and is back only reads for RETURN_QUIET_H (no
# list changes, no follows), and the whole pool makes one list change at a time, LIST_WRITE_GAP apart: on 2026-11-23
# nine burners unlocked by hand were switched on 20 s apart, each added the members its list lacked, and X locked
# eight of them again on their second add (poller.py came_back, sync_list)
RETURN_QUIET_S = float(os.environ.get("XCRAWL_RETURN_QUIET_H", "24")) * 3600
LIST_WRITE_GAP_S = (float(os.environ.get("XCRAWL_LIST_WRITE_GAP_MIN", "20")), float(os.environ.get("XCRAWL_LIST_WRITE_GAP_MAX", "60")))
# and when a burner is lost, no burner changes a list for LIST_HOLD_H after it (`follows resume` ends this too): the
# follow hold stopped follows only, so a lock on one burner's list add left the others free to make the same add
LIST_HOLD_S = float(os.environ.get("XCRAWL_LIST_HOLD_H", "6")) * 3600
# the tracker only reads: no follow, unfollow, bell change, list add or remove, and no new list, by any burner, until
# this is taken out and the service restarted. Set by the owner on 2026-11-24: since X locked the burners on 11-18,
# every kind of write they tried after being unlocked got accounts locked again (list adds: eight of ten on 11-23; the
# one follow tried on 11-24: its account). A tracked account that is on no list and no bell is then not read at all
READ_ONLY = os.environ.get("XCRAWL_READ_ONLY", "").strip().lower() in ("1", "true", "yes", "on")
# share of X's per-account limit each feed may use; the bell is the main feed, the rest are backups
FEED_UTIL = {"bell": float(os.environ.get("XCRAWL_BELL_UTIL", "0.8")),
             "following": float(os.environ.get("XCRAWL_FOLLOWING_UTIL", "0.2")),
             "list": float(os.environ.get("XCRAWL_LIST_UTIL", "0.2")),
             # direct reads of the tracked accounts on no list and no bell; idle while there are none
             "timeline": float(os.environ.get("XCRAWL_TIMELINE_UTIL", "0.5"))}
# a tracked account X has no timeline for (suspended, deleted, an id X cannot find) is asked again after this
TIMELINE_GONE_S = float(os.environ.get("XCRAWL_TIMELINE_GONE_H", "6")) * 3600
# a tracked account's older posts, read backwards from its own timeline (history.py) on the tracker's logins: one page
# (about 20 posts) at most every HISTORY_GAP_S across the whole pool, an account's pull ends after HISTORY_PAGES pages or
# at a page whose posts are older than HISTORY_DAYS. On 2026-12-08 the timeline feed read 9 accounts at 0.5 of X's 50
# UserTweets a login per 15 min, one read every 5.1 s across 7 logins: a page every 30 s adds about 4 a login per window
HISTORY_ON = os.environ.get("XCRAWL_HISTORY_ON", "1").strip().lower() not in ("0", "false", "no", "off")
HISTORY_PAGES = int(os.environ.get("XCRAWL_HISTORY_PAGES", "40"))
HISTORY_DAYS = float(os.environ.get("XCRAWL_HISTORY_DAYS", "365"))
HISTORY_GAP_S = float(os.environ.get("XCRAWL_HISTORY_GAP_S", "30"))
PROFILE_TTL_S = int(os.environ.get("XCRAWL_PROFILE_TTL", str(6 * 3600)))


def _range(name: str, default: tuple[float, float]) -> tuple[float, float]:
    try:
        a, b = (float(x) for x in os.environ[name].split("-"))
        return (a, b) if a <= b else (b, a)
    except (KeyError, ValueError):
        return default


# lookups (profiles, timelines, posts): each account keeps a day of its own, see lookup.py
LOOKUP_HOURLY = _range("XCRAWL_LOOKUP_HOURLY", (15, 40))       # requests one account may make in an hour, drawn per hour
LOOKUP_SLEEP_H = _range("XCRAWL_LOOKUP_SLEEP_H", (6, 8))       # hours each account sleeps a day
LOOKUP_QUIET = float(os.environ.get("XCRAWL_LOOKUP_QUIET", "0.15"))    # share of account-hours with a few requests at most
LOOKUP_BURST = float(os.environ.get("XCRAWL_LOOKUP_BURST", "0.2"))     # share of gaps that are a quick follow-up (1.5-6 s)
LOOKUP_BREAK = float(os.environ.get("XCRAWL_LOOKUP_BREAK", "0.03"))    # share of gaps that are a 5-20 min break
LOOKUP_FILL = float(os.environ.get("XCRAWL_LOOKUP_FILL", "0.85"))      # an hour uses about this share of its budget
# the tracker comes first: with no lookup account in the pool, API lookups wait (503) rather than use its burners;
# 1 lends them the burners (each on the same human day) until the first lookup account is imported
LOOKUP_FALLBACK = os.environ.get("XCRAWL_LOOKUP_FALLBACK", "0") == "1"

# API keys (keys.py): an agent key never takes one of the last AGENT_RESERVE free lookup accounts (those are for the
# owner's own services), agent keys together make at most AGENT_HOURLY reads an hour, and a new key's quota is KEY_QUOTA reads
# a day unless `keys add --quota` says otherwise
AGENT_RESERVE = int(os.environ.get("XCRAWL_AGENT_RESERVE", "3"))
AGENT_HOURLY = int(os.environ.get("XCRAWL_AGENT_HOURLY", "120"))
KEY_QUOTA = int(os.environ.get("XCRAWL_KEY_QUOTA", "300"))
# the biggest page a client may ask of a follower, following or member list; a page is one read whatever its size
PAGE_MAX = int(os.environ.get("XCRAWL_PAGE_MAX", "100"))
# profiles one UsersByRestIds read may carry (engine.users_by_ids); X answered 200 in one on 2026-10-28
BATCH_MAX = int(os.environ.get("XCRAWL_BATCH_MAX", "100"))
# the following tracker (follows.py): accounts in role "follows" read the watched accounts' following counters in
# batches (BATCH_MAX a read) and a Following page when one moved. Reads each account may make an hour (the tick
# between batch reads is 3600 / (accounts * this), at least MIN_TICK), how often an account gets a page read anyway
# (a follow and an unfollow between two counter reads cancel out), the page size, and whether the live tracker's
# burners may do this while no follows account exists (they read at X's limits already; a new op on them is new risk)
FOLLOWS_READS_PER_HOUR = int(os.environ.get("XCRAWL_FOLLOWS_READS_PER_HOUR", "240"))
FOLLOWS_MIN_TICK_S = float(os.environ.get("XCRAWL_FOLLOWS_MIN_TICK_S", "1"))
FOLLOWS_SWEEP_S = int(os.environ.get("XCRAWL_FOLLOWS_SWEEP_S", "3600"))
FOLLOWS_PAGE = int(os.environ.get("XCRAWL_FOLLOWS_PAGE", "100"))
FOLLOWS_ON_BURNERS = os.environ.get("XCRAWL_FOLLOWS_ON_BURNERS", "0") == "1"
# GET /profiles/by_ids reads through the follows and batch accounts: least seconds between two of its reads, whoever asks, so a
# sweep of thousands of profiles stays a trickle beside the tracker's own reads
BY_IDS_GAP_S = float(os.environ.get("XCRAWL_BY_IDS_GAP_S", "15"))
# behind nginx: the client address comes from X-Forwarded-For when the proxy is one of these (uvicorn forwarded_allow_ips)
TRUST_PROXY = os.environ.get("XCRAWL_TRUST_PROXY", "127.0.0.1")
# pictures and videos of stored posts, saved on our side (media.py) from X's public CDN, never through an X account or a
# pool proxy. On 2026-12-08 3,235 of 7,962 stored posts carried media (2,357 photos, 1,203 videos, 97 gifs, and 2,831
# more inside quoted or retweeted posts) and nothing but X's links to them was kept: a deleted post takes its media along.
# MEDIA_MAX_MB caps one file (a stored photo averaged 175 KB, the largest of 41 sampled 1.9 MB; a video is far more);
# MEDIA_TRIES is how often a failed download is tried in all (403/404/410 is final at once)
MEDIA_DIR = os.environ.get("XCRAWL_MEDIA", os.path.join(DATA, "media"))
MEDIA_ON = os.environ.get("XCRAWL_MEDIA_ON", "1").strip().lower() not in ("0", "false", "no", "off")
MEDIA_WORKERS = int(os.environ.get("XCRAWL_MEDIA_WORKERS", "3"))
MEDIA_MAX_MB = float(os.environ.get("XCRAWL_MEDIA_MAX_MB", "300"))
MEDIA_TRIES = int(os.environ.get("XCRAWL_MEDIA_TRIES", "4"))
# off: a post stored by the older-posts pull (history.py) keeps its pictures and video thumbs, not the videos' files
MEDIA_HISTORY_VIDEOS = os.environ.get("XCRAWL_MEDIA_HISTORY_VIDEOS", "0").strip().lower() in ("1", "true", "yes", "on")
# downloads wait while the disk under MEDIA_DIR has less free: the server's root disk was at 90% on 2026-11-27
# and other services on it need room too; MEDIA_DIR belongs on another disk there
MEDIA_MIN_FREE_GB = float(os.environ.get("XCRAWL_MEDIA_MIN_FREE_GB", "10"))
