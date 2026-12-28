"""Diagnostic inputs only, derived from verified COPY data. No raw fields leave the host."""

import json
from collections import Counter, defaultdict
from datetime import datetime
from hashlib import sha256

from pipeline_history import HISTORY, require, validate_history
from pipeline_scale import ANCHOR, UNIT, lines


def prepare(path):
    data, _ = validate_history()
    item = data["copies"][3]
    schema = item["columns"]
    ecs, stamp = schema.index("ecs_data"), schema.index("event_time_utc")
    anchor = ANCHOR.replace(tzinfo=None)
    groups = defaultdict(lambda: (Counter(), set(), set(), set()))
    for line in lines(item):
        fields = line.split(b"\t")
        k = (datetime.fromisoformat(fields[stamp].decode("ascii")) - anchor) // UNIT
        if not 0 <= k < 20613:
            continue
        document = json.loads(fields[ecs].replace(b"\\\\", b"\\"))
        require(document["event"]["dataset"] == "loghub.bgl", "event selection")
        n, nodes, services, messages = groups[k]
        node, service = document.get("host", {}).get("id"), document.get("service", {}).get("name")
        message = document.get("message")
        if node is not None and node != "UNKNOWN":
            nodes.add(node)
        if service is not None and service != "UNKNOWN":
            services.add(service)
        if message is not None and message != "[no message]":
            messages.add(message)
        n["events"] += 1
        n[service] += 1
        n[document.get("log", {}).get("level")] += 1
    rows = []
    for k, (n, nodes, services, messages) in sorted(groups.items()):
        rows.append(
            [
                k,
                [
                    n["events"],
                    len(nodes),
                    len(services),
                    *(n[c] for c in ("KERNEL", "APP", "MMCS", "FATAL", "FAILURE", "ERROR", "WARNING")),
                    (n["FATAL"] + n["FAILURE"]) / n["events"],
                    len(messages),
                ],
            ]
        )
    require(len(rows) == 8621 and sum(v[0] for _, v in rows) == 4747310, "history size")
    require(rows[512][0] == 1240 and rows[2][1] == [80, 48, 2, 40, 40, 0, 40, 0, 0, 0, 0.5, 21], "grid")
    encoded = json.dumps(rows, allow_nan=False).encode("ascii")
    signature = sha256(encoded).hexdigest()
    require(signature == "c75f05321994a29e6e7d0b3684feb12d89af5036d4b79eec459ea2c6af53fb99", "vectors")
    preview = json.loads((HISTORY / "3B.preview.json").read_bytes())
    keys = [feature["key"] for feature in preview["aggregate_rule"]["features"]]
    require(len(keys) == 12 and keys[7] == "failure", "enriched order")
    path.write_text(json.dumps({"keys": keys, "rows": rows}, allow_nan=False), encoding="ascii")
    print("diagnostic input", len(rows), signature, flush=True)
    return len(rows) - 512
