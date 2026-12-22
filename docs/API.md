# xcrawl API

xcrawl is a read-only X (Twitter) API served from your own pool of X accounts. It answers profile, timeline, post,
search, follower, list and community reads with no credits and no third-party service in between. Under `/twitter/`
the paths, parameters and field names are twitterapi.io's, so anything written for `https://api.twitterapi.io` works
here by changing the base URL and the key; next to those are xcrawl's own routes (posts the live tracker stored, with
contract addresses detected, a websocket of new posts, saved media). It reads only: there are no write endpoints, and
nothing here can post, like, follow, DM or run webhook filters.

## Connecting

`$XCRAWL_URL` in the examples below is wherever you run the server: for example `http://127.0.0.1:8788` locally, or
`https://your-host` behind the nginx config in `deploy/`.

- **Local.** `python -m xcrawl serve` listens on `127.0.0.1:8788` by default (`XCRAWL_HOST`, `XCRAWL_PORT`). Every
  route answers there.
- **Public port (optional).** `deploy/nginx-xcrawl-api.conf` puts nginx on 443 in front of the local port: TLS only,
  10 requests a second per address (burst 30), and the local-only routes (below) not forwarded. A self-signed
  certificate works if clients pin it with `--cacert` (below); with a hostname pointed at the server,
  `certbot --nginx -d <host>` gives you a certificate every client already trusts.
- **SSH tunnel (optional).** To use the local-only routes from another machine, forward the local port:
  `ssh -N -L 8788:127.0.0.1:8788 you@your-host`, then `XCRAWL_URL=http://127.0.0.1:8788`.

Every request carries a key:

```
X-API-Key: xk_xxxxxxxx_...
```

(`Authorization: Bearer xk_...` works too.) Keys are made only by the owner, on the server
(`python -m xcrawl keys add <name>`, see [Managing keys](#managing-keys)); there is no sign-up and no route that creates
one. A key that fails ten times from one address locks that address out for ten minutes.

With a self-signed certificate, save it once and pass it to your client:

```bash
# once: fetch and keep the certificate (check its fingerprint against the one the server's owner gave you)
openssl s_client -connect your-host:443 -servername your-host </dev/null 2>/dev/null | openssl x509 > xcrawl-ca.pem
openssl x509 -in xcrawl-ca.pem -noout -fingerprint -sha256

# then
export XCRAWL_CA=$PWD/xcrawl-ca.pem
curl --cacert "$XCRAWL_CA" -H "X-API-Key: $XCRAWL_KEY" "$XCRAWL_URL/twitter/user/info?userName=solana"
```

Python: `requests.get(url, headers={"X-API-Key": key}, verify=os.environ["XCRAWL_CA"])`.
Node: `new Agent({ ca: fs.readFileSync(process.env.XCRAWL_CA) })` or `NODE_EXTRA_CA_CERTS=$XCRAWL_CA`.

## Reads, quotas and waiting

The unit is a **read**: one request to X. One profile, one page of a timeline, one page of a follower list, one
post by id. A page is one read however many items it holds. A pool makes only so many reads a day (each lookup
account is paced like a person, about 9-10 reads an hour on average over a day), and the owner's own services come
first, so:

- `GET /me` tells a key what it has: `{"name", "kind", "quota_day", "used_today", "left_today", "used_this_hour"}`.
- An **agent** key (the default kind) has a daily quota (300 reads unless the owner set another), and all agent keys
  together make at most 120 reads an hour. Past either, the answer is `429` with `Retry-After` seconds and a JSON
  body `{"error": "quota" | "agent_cap", "message": ..., "retry_after_s": N}`.
- When no pool account is free at that moment, an agent key gets `503 {"error": "pool_unavailable", "retry_after_s": N}`
  with a `Retry-After` header at once; it does not wait, and it never takes the last free accounts (those are kept for
  the owner's own services). Sleep `Retry-After` seconds and ask again; it is usually under two minutes. A **service**
  key (the owner's own services) waits up to 20 s for an account before the same 503.
- Reads are cheapest when you ask for what you need: pass `userId` instead of `userName` where allowed (saves the
  resolve), use `cursor` only when the first page was not enough, and remember `user/info` is cached for six hours
  (`fresh=1` forces a read).

## Endpoints: twitterapi.io-compatible

All are `GET` under `/twitter/`. Responses are twitterapi.io's: `status` (`success` | `error`), `msg`, `code`,
and for paged lists `has_next_page` + `next_cursor` (pass it back as `cursor`; the first page is `cursor=""`).

### Users

| Path | Parameters | Returns | Reads |
|---|---|---|---|
| `/twitter/user/info` | `userName` (or `userId`), `fresh=1` | `{"data": UserInfo}`; unknown handle: `{"status":"error","msg":"user not found"}` (HTTP 200); suspended: `data.unavailable: true`, `data.unavailableReason: "suspended"` | 1, or 0 from the 6-hour cache |
| `/twitter/user/batch_info_by_ids` | `userIds` (comma-separated, 100 at most) | `{"users": [UserInfo]}` in the order asked; an id X does not describe (deactivated, suspended, or hidden from this read) is left out, so match by `id` | 1 per call |
| `/twitter/user/about` | `userName` | `{"data": {"account_based_in", "username_changes", "is_identity_verified", ...}}` | 1 |
| `/twitter/user/search` | `query`, `cursor` | `{"users": [UserInfo], ...}` | 1 a page |
| `/twitter/user/last_tweets` | `userName` or `userId`, `cursor`, `includeReplies` | `{"data": {"pin_tweet": Tweet or null, "tweets": [Tweet]}, "has_next_page", "next_cursor"}`, newest first, 20-40 a page | 1 a page (+1 to resolve a handle not cached) |
| `/twitter/user/media` | `userName` or `userId`, `cursor` | `{"tweets": [Tweet]}` with photos or video | 1 a page |
| `/twitter/user/mentions` | `userName`, `sinceTime`, `untilTime` (unix s), `cursor` | `{"tweets": [Tweet]}` mentioning the account, newest first | 1 a page |
| `/twitter/user/followers` | `userName` or `userId`, `cursor`, `pageSize` 20-100 | `{"followers": [UserInfo]}` newest followers first | 1 a page |
| `/twitter/user/followings` | same | `{"followings": [UserInfo]}` | 1 a page |
| `/twitter/user/verified_followers` | same | `{"users": [UserInfo]}` | 1 a page |

### Posts

| Path | Parameters | Returns | Reads |
|---|---|---|---|
| `/twitter/tweets` | `tweet_ids` (comma-separated, 20 at most) | `{"tweets": [Tweet]}`; a deleted or withheld post is left out, match by id | 1 per id |
| `/twitter/tweet/advanced_search` | `query`, `queryType` = `Latest` (default) or `Top`, `cursor` | `{"tweets": [Tweet]}` | 1 a page |
| `/twitter/tweet/replies` | `tweetId`, `sinceTime`, `untilTime`, `cursor` | `{"tweets": [Tweet]}` direct replies | 1 a page |
| `/twitter/tweet/quotes` | `tweetId`, `sinceTime`, `untilTime`, `cursor` | `{"tweets": [Tweet]}` quote posts, newest first | 1 a page |
| `/twitter/tweet/retweeters` | `tweetId`, `cursor` | `{"users": [UserInfo]}` | 1 a page |
| `/twitter/tweet/thread_context` | `tweetId`, `cursor` | `{"tweets": [Tweet]}` the conversation the post is in | 1 a page |

Search operators are X's own: `from:handle`, `to:handle`, `"exact phrase"`, `-word`, `#tag`, `$TICKER`,
`min_faves:100`, `min_retweets:10`, `since:2026-10-01`, `until:2026-10-20`, `since_time:1760000000` (unix seconds),
`filter:links`, `-filter:replies`, `lang:en`, `url:pump.fun`.

### Lists, communities, trends

| Path | Parameters | Returns | Reads |
|---|---|---|---|
| `/twitter/list/tweets` | `listId`, `cursor` | `{"tweets": [Tweet]}` | 1 a page |
| `/twitter/list/members` | `listId`, `cursor` | `{"members": [UserInfo]}` | 1 a page |
| `/twitter/community/info` | `communityId` | `{"data": {"id", "name", "description", "memberCount", "moderatorCount", "rules", ...}}` | 1 |
| `/twitter/community/members` | `communityId`, `cursor` | `{"members": [UserInfo]}` | 1 a page |
| `/twitter/community/moderators` | `communityId`, `cursor` | `{"moderators": [UserInfo]}` | 1 a page |
| `/twitter/community/tweets` | `communityId`, `cursor` | `{"tweets": [Tweet]}` | 1 a page |
| `/twitter/trends` | `count` (30), `woeid` accepted, not applied | `{"trends": [{"trend": {"name", "target": {"query"}, "rank"}}]}`: X's Trending tab as the pool account sees it. Since 2026-10-20 X refuses the timeline our engine asks for, so this answers `status: "error"` with `trends: []` until the engine catches up; use `tweet/advanced_search` with `queryType=Top` meanwhile | 1 |

### The Tweet object

```json
{
  "type": "tweet", "id": "1858000000000000001", "url": "https://x.com/RobinhoodApp/status/1858000000000000001", "twitterUrl": "...",
  "text": "gm & $HOOD #stocks", "source": "Twitter for iPhone", "lang": "en",
  "createdAt": "Tue Dec 10 07:00:30 +0000 2024",
  "retweetCount": 4, "replyCount": 3, "likeCount": 5, "quoteCount": 6, "viewCount": 90, "bookmarkCount": 7,
  "isReply": false, "inReplyToId": "", "inReplyToUserId": "", "inReplyToUsername": "", "conversationId": "1858000000000000001",
  "displayTextRange": [0, 18], "isLimitedReply": false, "possiblySensitive": false, "isQuoteStatus": false,
  "author": { "...": "UserInfo, see below" },
  "entities": { "hashtags": [{"text": "stocks", "indices": [10, 17]}], "symbols": [{"text": "HOOD", "indices": [5, 10]}],
                "urls": [{"url": "https://t.co/xyz", "expanded_url": "https://example.com/x", "display_url": "example.com/x", "indices": [27, 44]}],
                "user_mentions": [{"id_str": "2", "name": "Some One", "screen_name": "someone", "indices": [18, 26]}] },
  "extendedEntities": { "media": [{"type": "photo", "media_url_https": "https://pbs.twimg.com/media/p.jpg", "url": "..."}] },
  "quoted_tweet": null, "retweeted_tweet": null
}
```

A retweet has `retweeted_tweet` set (the original); a quote post has `quoted_tweet`; both one level deep.
`text` is the full text with HTML entities decoded. Video media carries `video_info.variants` (mp4 URLs by bitrate).

### The UserInfo object

```json
{
  "type": "user", "id": "1265037073", "userName": "RobinhoodApp", "name": "Robinhood", "url": "https://x.com/RobinhoodApp",
  "description": "Trade.", "location": "Menlo Park", "profilePicture": "https://pbs.twimg.com/...png", "coverPicture": "",
  "followers": 1391455, "following": 33, "statusesCount": 16054, "mediaCount": 12, "favouritesCount": 7, "listedCount": 900,
  "createdAt": "2013-03-13T17:42:06.000000Z",
  "isBlueVerified": true, "verifiedType": "Business", "protected": false, "pinnedTweetIds": ["1858000000000000000"],
  "profile_bio": { "description": "Trade.", "entities": { "description": { "urls": [{"url": "https://t.co/abc", "expanded_url": "https://robinhood.com", "display_url": "robinhood.com", "indices": [7, 23]}] }, "url": { "urls": [] } } },
  "canDm": false, "isAutomated": false, "automatedBy": "", "unavailable": false, "unavailableReason": "", "message": "",
  "withheldInCountries": [], "affiliatesHighlightedLabel": {}, "possiblySensitive": false, "hasCustomTimelines": false, "isTranslator": false
}
```

`createdAt` is ISO on `/twitter/user/info` and X's classic form (`Wed Mar 13 17:42:06 +0000 2013`) inside tweets,
as on twitterapi.io. `canDm`, `isAutomated`, `withheldInCountries`, `profile_bio.entities.url` have no source in
what we read from X and carry their empty values.

### Differences from twitterapi.io, in one place

- Everything costs reads from a shared pool, not credits: quotas and the 429/503 answers above.
- `trends` ignores `woeid` and is unavailable while X refuses the engine's trending timeline (it says so with `status: "error"`); `user/followers` pages come as X returns them (`pageSize` is asked, not promised; 50 seen).
- `tweets` takes 20 ids a call, one read each (twitterapi.io batches 50 in one); `batch_info_by_ids` takes 100 ids
  for ONE read (X's own batch lookup), the cheap way to watch many accounts' `following` / `statusesCount` counters.
- `tweet/quotes` ignores `includeReplies`; `user/last_tweets` holds 20-40 posts a page with the pinned post apart.
- Extra fields are present and harmless: `twitterUrl` next to `url`, `protected`, `listedCount`, `isQuoteStatus`,
  `entities.symbols`, `extendedEntities.media`, `cached` on `user/info`.
- No write endpoints, no article bodies, no webhook rules, no Spaces.

## Endpoints: xcrawl's own

Richer than the compatible ones where it matters, and with contract-address detection on every post.

| Path | What | Reads |
|---|---|---|
| `GET /profile/{handle}?fresh=1` | `{"status": live \| protected \| suspended \| unavailable \| not_found, "profile": {id, handle, name, bio, avatar, banner, followers, following, posts, listed, created_at, verified, blue, protected, location, links, pinned_ids}, "cached"}` | 1, cached 6 h |
| `GET /profiles/by_ids?ids=` (owner or admin key) | up to 100 ids, comma-separated: `{"fetched_at", "users": [{"id", "status", "profile"}]}` in the order asked, every id answered (`unknown`: X left it empty). Reads through the `follows` and `batch` accounts, never a lookup account; one read at a time, `XCRAWL_BY_IDS_GAP_S` apart, a caller that comes sooner waits | 1 for all of them |
| `GET /profiles/by_names?names=` (owner or admin key) | up to 100 handles, comma-separated: `{"fetched_at", "users": [{"handle", "status", "profile"}]}` in the order asked, for accounts whose id is not known yet; `not_found`: nobody has the handle. The lane and spacing of `/profiles/by_ids` | 1 for all of them |
| `GET /user/{handle}/tweets?limit=20&replies=0` | posts, each with `kind` (post, reply, quote, retweet), `metrics`, `media`, `links`, `detect: {cas, tickers, has_ca, has_ticker}` | 1 per 20-40 |
| `GET /user/{handle}/last?uid=<id>` | the newest own post (no retweets or replies), or `null`; with `uid` one read | 1 (2 without uid) |
| `GET /tweet/{id}` | one post, 404 when deleted | 1 |
| `GET /search?q=&limit=20&product=Latest` | posts for a search | 1 per 20 |
| `GET /feed?only_ca=1&author=&author_id=&before_ms=&limit=50` | posts the live tracker stored from tracked accounts (newest first, by when they were posted), older posts pulled from their timelines included (`"via": "history"`, below); `only_ca=1` keeps the ones with a contract address; `author` is a handle (every account that held it), `author_id` one account (digits) | 0 |
| `GET /history` | each tracked account's pull of its older posts, untracked accounts' too: `{id, handle, status, pages, posts_new, oldest_ms, why, at_ms}` (below) | 0 |
| `GET /authors?q=&limit=100&offset=0` | every account the tracker ever stored a post from, one row per account id, plus tracked accounts with no post yet: `{id, handle, handles, name, avatar, avatar_local, posts, calls, first_ms, last_ms, tracked}` (below) | 0 |
| `GET /tracked` | the tracked accounts, their lanes (`posts`, `follows`), their live coverage and `following_count` | 0 |
| `GET /follows?author=&before_ms=&limit=50` | new follows the following tracker alerted (newest first): `{id, at_ms, by: {id, handle, name, avatar}, user: profile, following_count, via: count \| sweep}` | 0 |
| `WS /stream?token=<key>` | live `{"type": "post", "post": {...}}` for every tracked account's new post, `{"type": "follow", "follow": {...}}` when a watched account follows someone (the `/follows` shape), `{"type": "media", "post": {...}}` when a new post's pictures, videos and author's avatar are saved (below), a `ping` every 20 s | 0 |
| `GET /media/{post_id}/{name}` | a picture or video saved on our side, the file a post's `local` / `local_thumb` points to; 404 until it is saved | 0 |
| `GET /media/avatar/{author_id}/{name}` | an avatar saved on our side, the file a post's `author.avatar_local` (and `/authors` `avatar_local`) points to; 404 until it is saved | 0 |
| `GET /media-stats` | saved files and bytes by kind and status, the queue, posts with media and posts with every file saved, `avatars: {saved, gone, error, untried, bytes}`, `backfill: {queued, left}` | 0 |
| `GET /health` | pool size, tracker lag over the last hour, `media: {queue, saved, gone, errors, avatars: {saved, gone, errors}, last_error}` since start, `history: {on, queued, running, done, gone, pages_last_hour, posts_new_total, paused}`, `ops: {at_ms, age_s, count, by, failing_since_ms, last_try_ms, retry_at_ms, last_error, tried, new_client}` (when the request ids were last read; `failing_since_ms` is set while refreshes fail) | 0 |
| `GET /me` | your key's allowance | 0 |
| `GET /docs/api.md` | this file | 0 |

Owner only (the token or an admin key): `POST /tracked {"handles": [...], "tags": [...], "posts": true, "follows": false}`
(an already tracked handle takes the flags sent), `PATCH /tracked/{handle} {"posts": bool, "follows": bool}` (either may be
left out), `DELETE /tracked/{handle}`, `GET /accounts`, `POST /media/backfill?limit=500` (below), `POST /history/{handle}`
(below).

Local only: the nginx config (`deploy/nginx-xcrawl-api.conf`) does not forward `/stream`, `/tracked`, `/accounts`,
`/history`, `/authors`, `/media/...` (files, avatars, backfill) or `/media-stats`: they are a 404 on the public port.
They say who is and was tracked; use them on the server itself (`http://127.0.0.1:8788`) or through an SSH tunnel to
it. `/feed` stays public, and its `local` / `avatar_local` links are paths on the local address.

### Accounts and handles

A handle can be given up and registered again by someone else. Say @acme_finance posted from account
1900000000000000001, gave the handle up, and account 1900000000000000002 registered it later: `/feed?author=` is by
handle, so it shows both. A page that has the account's id (`post.author.id`, `/authors` `id`, `/tracked` `user_id`)
should pass `author_id` instead.

`/authors` has one row per account id, newest post first, tracked accounts with no post last. A handle two accounts
held is two rows (@acme_finance: one for each id); an account that renamed is one row.

```json
{"id": "1900000000000000001", "handle": "Acme_finance", "handles": ["Acme_finance"], "name": "Acme",
 "avatar": "https://pbs.twimg.com/profile_images/1/a_normal.jpg",
 "avatar_local": "/media/avatar/1900000000000000001/3f2a9c0d1e4b5a67.jpg",
 "posts": 8, "calls": 1, "first_ms": 1764000000000, "last_ms": 1764500000000, "tracked": false}
```

- `id`: the account's id (a string). `handle`, `name` and `avatar` (X's link) are from its newest stored post, the
  handle as X writes it. `handles`: every handle it posted under, newest first, each once.
- `avatar_local`: our saved copy of that avatar (below), or `null` while it is not saved.
- `posts`: its stored posts; `calls`: those with a contract address; `first_ms` / `last_ms`: its oldest and newest.
- `tracked`: the id is tracked now. A tracked account with no stored post has `posts: 0`, `first_ms`/`last_ms`
  `null`, its tracked handle in `handles`, and its name and avatar from when it was added.
- `q` matches a part of any of the handles or of the name, in any case; `%` and `_` in it are plain characters.
  `limit` is 500 at most, `offset` pages.

### Pictures and videos saved on our side

Every post the tracker stores has its media saved by xcrawl: the post's own, and those of the post it quotes or
retweets. Photos at their original size, a video's or gif's mp4 and its thumb, fetched from X's public CDN without
any account. When a post's files are done, its stored media dicts gain links on this API, and for a post the tracker
just alerted (`{"type": "post"}`) `/stream` sends `{"type": "media", "post": {...}}` with the whole updated post (a
new type on purpose: a client that knows only `post`, `update` and `follow` ignores it). Older posts saved by a
backfill, and a newly added account's history, are not announced: read them again from `/feed`.

```json
"media": [
  {"type": "photo", "url": "https://pbs.twimg.com/media/Gx.jpg", "local": "/media/2130000000000000001/0.jpg"},
  {"type": "video", "thumb": "https://pbs.twimg.com/ext_tw_video_thumb/1/pu/img/T.jpg",
   "video": "https://video.twimg.com/ext_tw_video/1/pu/vid/avc1/720x1280/V.mp4?tag=12",
   "local": "/media/2130000000000000001/1.mp4", "local_thumb": "/media/2130000000000000001/1.thumb.jpg"}
]
```

- A video's or gif's `video` is its file (the best mp4) and is set on posts stored since 2026-12-08 (`url` is only
  ever a picture's link, so a page may keep drawing `url || thumb` as an image). Older videos have
  only `thumb`; their picture is saved, never the video (`local_thumb` without `local`).
- Files of the quoted post are `q0.jpg`, `q1.mp4`...; of the retweeted post `r0.jpg`...; their links sit on the
  `quoted.media` / `retweeted.media` dicts and are still under the outer post's id.
- No `local` means not saved (yet, or X no longer had it: a 403/404/410 is not asked again). Keep showing X's link then.
- `GET /media/{post_id}/{name}` needs a key like every route, so a browser `<img>` cannot load it directly: fetch it
  with the header, or have your server pass it on. The answer is `Cache-Control: private, max-age=31536000, immutable`.
- Owner only: `POST /media/backfill?limit=500` (20000 at most) queues stored posts that carry media never tried, or
  whose author's avatar was never tried, oldest first, behind every new post, and answers `{"queued",
  "already_queued", "remaining"}`; call it again until `remaining` is 0, and watch `/media-stats` `backfill`.

The post author's avatar is saved too, so a suspended account keeps its picture here. Its post's `author` then
carries `avatar_local` next to X's `avatar`, which stays as it was:

```json
"author": {"id": "1900000000000000002", "handle": "Acme_finance", "name": "Acme",
           "avatar": "https://pbs.twimg.com/profile_images/1866000000000000000/Ab_normal.jpg",
           "avatar_local": "/media/avatar/1900000000000000002/3f2a9c0d1e4b5a67.jpg"}
```

- The file is the 400x400 size of X's `_normal` link (the link itself when it has no such suffix), from
  `pbs.twimg.com` only. Its name is 16 hex digits of the link's sha256 and the link's extension.
- One download per account and link: every later post with the same link gets the same `avatar_local` without a new
  download. A changed avatar is a new link, so a new file beside the old one; older posts keep pointing at the old one.
- X's default avatar (`abs.twimg.com/sticky/default_profile_images/...`) is not saved: no `avatar_local`.
- A post with no media gets its avatar all the same, and for a new post the one `{"type": "media"}` message comes once
  its files and its avatar are both done. Only posts the tracker alerted are announced; a newly added account's
  history is saved without messages.
- `GET /media/avatar/{author_id}/{name}` needs a key and answers with the same headers as the files above.

### Older posts of tracked accounts

The live tracker records an account's posts from the moment it is added. Each tracked account's own timeline is also
read backwards, a page of about 20 posts at a time on the tracker's own X accounts, so a post made before we tracked
the account (a contract address in it, say) is on record even if X suspends the account later. These posts have the
shape of every other post (`detect`, `media`, `author.avatar_local` once saved) and carry `"via": "history"`. They are
never sent on `/stream` (no `post`, `update` or `media` message): read them from `/feed`, where they sit by when they
were posted. They do not count in `/health`'s lag.

- An account added with its posts lane on (or turned on) is pulled first; the accounts tracked before this existed are
  pulled in the order they were added. One page at most every 30 s for the whole pool, and the live tracker always
  comes first, so a pull of 40 pages takes 20 minutes or more, and 100 accounts at 40 pages each take 33 hours or
  more.
- A pull stops at the end of the account's timeline on X, after 40 pages (about 800 posts), or at a page whose posts
  are more than a year old (that page is kept). The owner sets these (`XCRAWL_HISTORY_PAGES`, `XCRAWL_HISTORY_DAYS`).
- Replies are not pulled: the timeline read is the account's posts and reposts (a repost is the account's post, `kind:
  "retweet"`, with the original in `retweeted`) and the replies in a thread of its own. X decides how far back a
  timeline goes, and an account suspended or deleted before its pull has no timeline to read.

`GET /history`, one row per account:

```json
{"id": "1900000000000000002", "handle": "acme_finance", "status": "done", "pages": 12, "posts_new": 208,
 "oldest_ms": 1733000000000, "why": "end", "at_ms": 1765200000000}
```

- `status`: `queued`, `running` (being read now; at most one), `done`, `gone` (X has no timeline for it), `off` (the
  account was untracked or its posts lane turned off; the row stays as a record).
- `pages`: pages read; `posts_new`: posts this pull stored that were not stored before; `oldest_ms`: the oldest post it
  reached (the pinned post aside), or `null`.
- `why` (when it stopped): `end` (X's timeline ended), `pages`, `age`, `error` (one page failed five times in a row; the
  owner can pull it again), `no timeline`, `untracked`; `null` while it runs.
- Rows come running first, then the queue in the order it is read, then the rest, latest change first.

Owner only: `POST /history/{handle}` pulls one tracked account again from its newest post, first in line, and answers
the row with `on` (false while the owner has the pull switched off: it is queued and nothing reads it); 404 when the
handle is not tracked, 409 when its posts lane is off.

## Errors

| Status | Meaning | What to do |
|---|---|---|
| 200 with `"status": "error"` | twitterapi.io's own convention: unknown user, no such community | nothing to retry |
| 400 | a parameter is missing or malformed (`{"detail": "..."}`) | fix the call |
| 401 | no key, or a bad or revoked key | ask the owner |
| 403 | an owner-only route | ask the owner |
| 404 | `/tweet/{id}` deleted, `/user/{handle}/...` unknown handle | nothing to retry |
| 429 | your quota or the agents' hourly cap (`Retry-After`) | wait, or ask the owner for a bigger quota |
| 503 `pool_unavailable` | no pool account free right now (`Retry-After`, usually under 2 min) | wait that long and retry; never treat as "not found" |

## Examples

```bash
# an env file of your choosing with XCRAWL_URL, XCRAWL_KEY and, for a pinned certificate, XCRAWL_CA
set -a; . ./xcrawl.env; set +a
x() { curl -s ${XCRAWL_CA:+--cacert "$XCRAWL_CA"} -H "X-API-Key: $XCRAWL_KEY" "$XCRAWL_URL$1"; }

x "/me"
x "/twitter/user/info?userName=solana" | jq '.data | {userName, followers, createdAt, isBlueVerified}'
x "/twitter/user/last_tweets?userName=solana" | jq '.data.tweets[:5][] | {createdAt, likeCount, text}'
x "/twitter/tweet/advanced_search?query=pump.fun%20min_faves:50&queryType=Latest" | jq '.tweets[:10][] | {author: .author.userName, likeCount, text}'
x "/twitter/user/followers?userName=solana&pageSize=100" | jq '.followers[] | .userName'
x "/twitter/tweet/replies?tweetId=1858000000000000001" | jq '.tweets | length'
x "/user/solana/last" | jq '{created_at, text, detect}'
x "/feed?only_ca=1&limit=20" | jq '.[] | {author: .author.handle, cas: .detect.cas, text}'
x "/feed?author_id=1900000000000000001&limit=20" | jq '.[] | {created_at, text, media: [.media[] | .local // .url // .thumb]}'
# local only (a 404 through the nginx config): XCRAWL_URL=http://127.0.0.1:8788 on the server or through an SSH tunnel
x "/authors?q=acme" | jq '.[] | {id, handle, handles, posts, calls, tracked}'
x "/authors?limit=1" | jq -r '.[0].avatar_local // empty' | while read -r p; do x "$p" > avatar.jpg; done
x "/media/1900000000000000003/0.thumb.jpg" > thumb.jpg      # an old video: its thumb is all there is
```

Paging:

```bash
cur=""
while :; do
  page=$(x "/twitter/user/followers?userName=solana&pageSize=100&cursor=$cur")
  echo "$page" | jq -r '.followers[].userName'
  [ "$(echo "$page" | jq -r .has_next_page)" = true ] || break
  cur=$(echo "$page" | jq -r .next_cursor | jq -sRr @uri)
done
```

## Managing keys

On the server, in the folder xcrawl runs in, with the same environment the server runs with (for example the
gitignored `secrets/env`, loaded with `set -a; . ./secrets/env; set +a`):

```bash
cd /path/to/xcrawl
uv run python -m xcrawl keys add my-agent                            # agent, 300 reads/day
uv run python -m xcrawl keys add my-service --kind service --quota none
uv run python -m xcrawl keys add ops --kind admin --note "a second owner credential"
uv run python -m xcrawl keys list
uv run python -m xcrawl keys quota my-agent 800
uv run python -m xcrawl keys revoke my-agent
uv run python -m xcrawl keys usage 7                                  # reads per client per day, the owner included
```

The knobs are environment variables of the server (every one is in `docs/SETTINGS.md`): `XCRAWL_AGENT_RESERVE` (3
accounts kept free of agents), `XCRAWL_AGENT_HOURLY` (120 reads an hour for all agent keys), `XCRAWL_KEY_QUOTA` (300, a
new agent key's daily quota), `XCRAWL_PAGE_MAX` (100), `XCRAWL_PROFILE_TTL` (6 h), and for the older posts
`XCRAWL_HISTORY_ON` (1; 0 is off), `XCRAWL_HISTORY_PAGES` (40), `XCRAWL_HISTORY_DAYS` (365), `XCRAWL_HISTORY_GAP_S`
(30). The public port is nginx (`deploy/nginx-xcrawl-api.conf`): TLS, 10 requests a second per address, `/stream`,
`/tracked`, `/accounts`, `/history`, `/authors`, `/media/...` and `/media-stats` not forwarded (local only, above).
The API itself listens on 127.0.0.1:8788 unless `XCRAWL_HOST` / `XCRAWL_PORT` say otherwise.
