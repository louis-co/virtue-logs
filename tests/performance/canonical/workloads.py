"""Synthetic subsets of the published VictoriaLogs benchmark workloads.

Each producer computes its own expected query answers directly from source
events, without using results from either engine. See docs/benchmark-workloads.md.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import random
from collections import Counter, defaultdict, deque
from dataclasses import dataclass
from urllib.parse import urlencode

US = 1_000_000
MINUTE = 60 * US
HOUR = 60 * MINUTE
DAY = 24 * HOUR
START = int(dt.datetime(2024, 1, 2, tzinfo=dt.timezone.utc).timestamp()) * US


def stamp(us):
    secs, frac = divmod(us, US)
    base = dt.datetime.fromtimestamp(secs, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    return base + (f".{frac:06d}".rstrip("0") if frac else "") + "Z"


@dataclass
class Case:
    name: str
    query: str
    expected: list
    ordered: bool = False
    start: int | None = None
    end: int | None = None
    full_logs: bool = False

    @property
    def params(self):
        args = {"query": self.query, "allow_partial_response": "0"}
        if self.start is not None:
            args.update(start=stamp(self.start), end=stamp(self.end))
        return args


def kubernetes(n, rng, put):
    """A synthetic two-hour interval, sampled with the published lookbacks."""
    apps = (
        "checkout",
        "billing",
        "catalog",
        "gateway",
        "reports",
        "inventory",
        "fulfilment",
        "orders",
        "worker",
        "profiles",
    )
    streams = [(h, a) for h in range(125) for a in range(40)]
    end = START + 2 * HOUR
    errors = Counter()
    recent, common = deque(maxlen=100), deque(maxlen=100)
    buckets = Counter()
    messages = (
        "program loaded the region mapping for tenant {}",
        "indexed search results for account {}",
        "validated delivery addresses for order {}",
        "replayed queued events for session {}",
        "synchronized catalog records for account {}",
    )
    for i in range(n):
        if i % len(streams) == 0:
            rng.shuffle(streams)
        h, a = streams[i % len(streams)]
        host = f"node-{h:03}"
        app = f"{apps[a % 10]}-{a // 10}"
        when = START + i * (end - START) // n
        error = rng.randrange(14) == 0 or i == n - 1
        level = "error" if error else rng.choice(("info", "info", "info", "warn"))
        account = rng.randrange(100_000)
        msg = "program could not process order {}" if error else rng.choice(messages)
        event = {
            "timestamp": stamp(when),
            "message": msg.format(account),
            "level": level,
            "priority": rng.randrange(192),
            "host": host,
            "app": app,
            "k8s.cluster.name": "sandbox-east",
            "k8s.namespace.name": f"team-{a % 8}",
            "k8s.node.name": host,
            "k8s.pod.name": f"{app}-{h:03}-pod",
            "k8s.container.name": apps[a % 10],
            "k8s.container.restart_count": h % 5,
            "container.image.name": f"registry.invalid/{app}",
            "container.image.tag": f"v2.{a % 15}.{a % 4}",
            "deployment.environment": "synthetic",
            "cloud.region": f"region-{h % 3}",
            "cloud.availability_zone": f"zone-{h % 8}",
            "os.type": "linux",
            "service.version": f"3.{a % 12}.{a % 7}",
            "account_id": account,
            "request_id": f"req-{i:012}",
            "trace_id": f"{rng.getrandbits(128):032x}",
            "span_id": f"{rng.getrandbits(64):016x}",
            "http.method": rng.choice(("GET", "GET", "POST", "PUT")),
            "http.status_code": 503 if error else 200,
            "http.route": f"/v2/{apps[a % 10]}/:id",
            "http.response_bytes": rng.randrange(1, 50000),
            "client.address": f"192.0.2.{rng.randrange(1, 255)}",
            "network.protocol.version": rng.choice(("1.1", "2")),
            "duration_ms": rng.randrange(1, 3000),
            "retry_count": rng.randrange(3) if error else 0,
            "worker_id": rng.randrange(1, 48),
            "queue.name": f"queue-{a % 8}",
        }
        put(event)
        if when < end - HOUR:
            continue
        buckets[when // MINUTE * MINUTE] += 1
        if error:
            errors[app] += 1
        if error and when >= end - 5 * MINUTE:
            recent.append(event)
        if "program" in event["message"].split():
            common.append(event)

    def rows(events):
        out = []
        for event in reversed(events):
            row = dict(event)
            row["_time"] = row.pop("timestamp")
            row["_msg"] = row.pop("message")
            row["_stream"] = f'{{app="{row["app"]}",host="{row["host"]}"}}'
            out.append(row)
        return out

    def window(name, query, expected, width=HOUR, logs=False):
        return Case(name, query, expected, ordered=logs, start=end - width, end=end, full_logs=logs)

    target, count = errors.most_common(1)[0]
    return [
        window(
            "recent_errors",
            "level:=error | sort by (_time) desc | limit 100",
            rows(recent),
            5 * MINUTE,
            logs=True,
        ),
        window(
            "errors_by_app",
            "level:=error | stats by (app) count() as n",
            [{"app": key, "n": v} for key, v in errors.items()],
        ),
        window(
            "app_errors", f'{{app="{target}"}} level:=error | stats count() as n', [{"n": count}]
        ),
        window("needle", '"absentbenchword9d7" | limit 10', [], DAY),
        window(
            "common_token", '"program" | sort by (_time) desc | limit 100', rows(common), logs=True
        ),
        window(
            "time_buckets",
            "* | stats by (_time:1m) count() as n",
            [{"_time": stamp(t), "n": v} for t, v in buckets.items()],
        ),
    ]


def jetstream(n, rng, put):
    """A mix of nested commit records shaped like the Jetstream event feed."""
    post, repost, like = ("app.bsky.feed." + x for x in ("post", "repost", "like"))
    follow, block = "app.bsky.graph.follow", "app.bsky.graph.block"
    collections = (post, post, post, repost, like, like, like, follow, block)
    totals, creates, hours = Counter(), Counter(), Counter()
    users = defaultdict(set)
    first, last = {}, {}
    for i in range(n):
        # Millisecond differences with nonzero microsecond precision avoid
        # ambiguous half-millisecond ties in the duration calculation.
        when = START + i * (DAY // 1000) // n * 1000 + 123
        did = f"did:plc:{rng.randrange(max(10, n // 12)):024x}"
        coll = rng.choice(collections)
        op = rng.choice(("create",) * 8 + ("update", "delete"))
        change = {
            "rev": f"rev{i:010x}",
            "rkey": f"key{i:010x}",
            "operation": op,
            "collection": coll,
        }
        if op != "delete":
            record = {"$type": coll, "createdAt": stamp(when)}
            if coll == post:
                record.update(text=f"Synthetic update {i} about route {i % 23}", langs=["en"])
            elif coll in (like, repost):
                record["subject"] = {
                    "uri": f"at://{did}/{post}/key{i % 161}",
                    "cid": f"synthetic-{i % 161}",
                }
            else:
                record["subject"] = f"did:plc:{i % 71:024x}"
            change.update(record=record, cid=f"synthetic-{rng.getrandbits(96):024x}")
        put({"did": did, "kind": "commit", "time_us": when, "commit": change})
        totals[coll] += 1
        if op == "create":
            creates[coll] += 1
            users[coll].add(did)
            if coll in (post, repost, like):
                hours[coll, when // HOUR % 24] += 1
            if coll == post:
                first.setdefault(did, when)
                last[did] = when

    spans = {did: (last[did] - t) // 1000 for did, t in first.items()}
    authors = sorted(first, key=lambda d: (first[d], d))[:3]
    active = sorted(spans, key=lambda d: (-spans[d], d))[:3]
    create = "{kind=commit,commit.operation=create"
    posts = create + ",commit.collection=app.bsky.feed.post}"
    feed = create + r',commit.collection=~"app\\.bsky\\.feed\\.(post|repost|like)"}'
    field = "commit.collection"
    return [
        Case(
            "q1_collection",
            "* | by (commit.collection) count() n | sort (n desc, commit.collection)",
            [{field: c, "n": totals[c]} for c in sorted(totals, key=lambda c: (-totals[c], c))],
            ordered=True,
        ),
        Case(
            "q2_creators",
            create + "} | by (commit.collection) count() n, count_uniq(did) users"
            " | sort (n desc, commit.collection)",
            [
                {field: c, "n": creates[c], "users": len(users[c])}
                for c in sorted(creates, key=lambda c: (-creates[c], c))
            ],
            ordered=True,
        ),
        Case(
            "q3_hourly",
            feed + " | math floor(_time/1h)%24 hour"
            " | by (commit.collection, hour) count() n | sort (hour, commit.collection)",
            [
                {field: c, "hour": h, "n": hours[c, h]}
                for c, h in sorted(hours, key=lambda pair: (pair[1], pair[0]))
            ],
            ordered=True,
        ),
        Case(
            "q4_earliest",
            posts + " | by (did) min(_time) earliest | first 3 (earliest, did)",
            [{"did": d, "earliest": stamp(first[d])} for d in authors],
            ordered=True,
        ),
        Case(
            "q5_activity",
            posts + " | by (did) min(_time) tmin, max(_time) tmax"
            " | math round((tmax-tmin)/1e6) span_ms | keep did, span_ms"
            " | first 3 (span_ms desc, did)",
            [{"did": d, "span_ms": spans[d]} for d in active],
            ordered=True,
        ),
    ]


def hits(n, rng, put):
    """A narrow synthetic projection of the flat ClickBench web hits table."""
    users = set()
    by_region, by_model = defaultdict(set), defaultdict(set)
    ads, phrases, matches = Counter(), Counter(), Counter()
    earliest = []
    shortest = {}
    dates = set()
    width_sum = ad_sum = google = target_count = 0
    target = 435_090_000_000_000_100
    models = ("", "", "", "phone-a", "phone-b", "phone-c", "tablet-d")
    for i in range(n):
        when = stamp(START + i * 2 * DAY // n)
        uid = target + (rng.randrange(max(1, n // 4)) if i else 0)
        region = rng.randrange(160)
        model = rng.choice(models)
        ad = rng.choice((0, 0, 0, 1, 2, 3, 4, 5))
        # Pair widths to leave an exact mean even for odd input sizes.
        if i % 2 == 0:
            half = 0 if i == n - 1 else rng.choice((0, 160, 234, 320))
        width = 1600 + (half if i % 2 else -half)
        phrase = f"test phrase {rng.randrange(64):02}" if rng.randrange(4) else ""
        domain = rng.choice(("google", "search", "inventory", "catalog"))
        url = f"https://www.{domain}.invalid/page/{rng.randrange(1000):03}?hit={i:07}"
        put(
            {
                "WatchID": i + 1,
                "EventTime": when,
                "EventDate": when[:10],
                "CounterID": 20 + rng.randrange(64),
                "UserID": uid,
                "AdvEngineID": ad,
                "SearchEngineID": 1 + rng.randrange(5) if phrase else 0,
                "SearchPhrase": phrase,
                "RegionID": region,
                "URL": url,
                "Referer": f"https://news.invalid/topic/{i % 134}",
                "Title": f"Example {domain.title()} article {i % 2503}",
                "IsMobile": int(bool(model)),
                "MobilePhone": int(bool(model)),
                "MobilePhoneModel": model,
                "ResolutionWidth": width,
                "ResolutionHeight": 900,
                "ResolutionDepth": 24,
                "WindowClientWidth": width - 10,
                "WindowClientHeight": 872,
                "OS": rng.randrange(6),
                "UserAgent": rng.randrange(23),
                "IsRefresh": int(i % 31 == 0),
                "IsLink": int(i % 4 == 0),
                "IsDownload": int(i % 93 == 0),
                "ClientTimeZone": rng.randrange(-6, 7),
                "ClientEventTime": when,
                "TrafficSourceID": rng.randrange(8),
            }
        )
        users.add(uid)
        by_region[region].add(uid)
        if model:
            by_model[model].add(uid)
        if ad:
            ads[ad] += 1
        if phrase:
            phrases[phrase] += 1
            if len(earliest) < 10:
                earliest.append({"SearchPhrase": phrase})
        if "google" in url:
            google += 1
            if phrase:
                matches[phrase] += 1
                shortest[phrase] = min(shortest.get(phrase, url), url)
        target_count += int(uid == target)
        width_sum += width
        ad_sum += ad
        dates.add(when[:10])

    def ranked(counts):
        return sorted(counts, key=lambda x: (-counts[x], x))[:10]

    def distinct(groups, key):
        sizes = {g: len(ids) for g, ids in groups.items()}
        return [{key: g, "users": sizes[g]} for g in ranked(sizes)]

    return [
        Case("q01_count", "* | stats count() n", [{"n": n}]),
        Case("q02_attributed", "{AdvEngineID!=0} | stats count() n", [{"n": sum(ads.values())}]),
        Case(
            "q03_numeric",
            "* | stats sum(AdvEngineID) ad, count() n, avg(ResolutionWidth) width",
            [{"ad": ad_sum, "n": n, "width": width_sum // n}],
        ),
        Case("q05_unique", "* | stats count_uniq(UserID) users", [{"users": len(users)}]),
        Case(
            "q07_dates",
            "* | stats min(EventDate) earliest, max(EventDate) latest",
            [{"earliest": min(dates), "latest": max(dates)}],
        ),
        Case(
            "q08_ad_rank",
            "{AdvEngineID!=0} | by (AdvEngineID) count() n | sort (n desc, AdvEngineID)",
            [{"AdvEngineID": ad, "n": ads[ad]} for ad in ranked(ads)],
            ordered=True,
        ),
        Case(
            "q09_regions",
            "* | by (RegionID) count_uniq(UserID) users | first 10 (users desc, RegionID)",
            distinct(by_region, "RegionID"),
            ordered=True,
        ),
        Case(
            "q11_devices",
            "MobilePhoneModel:* | by (MobilePhoneModel) count_uniq(UserID) users"
            " | first 10 (users desc, MobilePhoneModel)",
            distinct(by_model, "MobilePhoneModel"),
            ordered=True,
        ),
        Case(
            "q13_phrases",
            "SearchPhrase:* | by (SearchPhrase) count() n | first 10 (n desc, SearchPhrase)",
            [{"SearchPhrase": p, "n": phrases[p]} for p in ranked(phrases)],
            ordered=True,
        ),
        Case("q20_id", f"UserID:={target} | keep UserID", [{"UserID": target}] * target_count),
        Case("q21_contains", "URL:*google* | stats count() n", [{"n": google}]),
        Case(
            "q22_search",
            "URL:*google* SearchPhrase:* | by (SearchPhrase) min(URL) url, count() n"
            " | first 10 (n desc, SearchPhrase)",
            [{"SearchPhrase": p, "url": shortest[p], "n": matches[p]} for p in ranked(matches)],
            ordered=True,
        ),
        Case(
            "q25_first",
            "SearchPhrase:* | first 10 (_time) | keep SearchPhrase",
            earliest,
            ordered=True,
        ),
    ]


SOURCES = {
    "kubernetes": (kubernetes, "timestamp", "host,app", "message"),
    "jetstream": (jetstream, "time_us", "kind,commit.collection,commit.operation", None),
    "hits": (hits, "EventTime", "AdvEngineID,CounterID", None),
}


class Fixture:
    """Generate a reusable NDJSON file and an offset index before starting a node."""

    def __init__(self, name, n, batch, seed, file):
        generate, ts, fields, msg = SOURCES[name]
        options = {"_time_field": ts, "_stream_fields": fields}
        if msg:
            options["_msg_field"] = msg
        self.path = "/insert/jsonline?" + urlencode(options, safe=",")
        self.name = name
        self.file = file
        self.offsets = [0]
        self.n = 0
        digest = hashlib.sha256()
        streams = set()
        keys = [key.split(".") for key in fields.split(",")]

        def value(event, parts):
            for part in parts:
                event = event[part]
            return event

        def put(event):
            streams.add(tuple(value(event, key) for key in keys))
            self.n += 1
            when = event[ts]
            if isinstance(when, int):
                when = stamp(when)
            if self.n == 1:
                self.first = when
            self.last = when
            line = json.dumps(event, separators=(",", ":")).encode() + b"\n"
            file.write(line)
            digest.update(line)
            if self.n % batch == 0 or self.n == n:
                self.offsets.append(file.tell())
                if file.tell() > 1 << 30:
                    raise ValueError("fixture exceeds 1 GiB cap")

        self.cases = generate(n, random.Random(seed), put)
        file.flush()
        if self.n != n or file.tell() != self.offsets[-1]:
            raise ValueError("wrong fixture size")
        self.bytes = file.tell()
        self.sha256 = digest.hexdigest()
        self.streams = len(streams)
        self.persisted = Case(
            "persisted",
            "* | stats count() n, count_uniq(_stream) streams, min(_time) earliest, max(_time) latest",
            [{"n": n, "streams": self.streams, "earliest": self.first, "latest": self.last}],
        )
