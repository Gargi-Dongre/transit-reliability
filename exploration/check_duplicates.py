import json
from collections import Counter, defaultdict

PATH = "data/samples/vehicles_stream.jsonl"

# Group full payloads by (vehicle_id, updated_at), in arrival order
groups = defaultdict(list)
with open(PATH) as f:
    for line in f:
        e = json.loads(line)
        if e["event"] in ("add", "update"):
            key = (e["data"]["id"], e["data"]["attributes"]["updated_at"])
            groups[key].append(e["data"])


def differences(a, b):
    """Return {field: (old, new)} for attributes and relationships that differ."""
    diffs = {}
    for k in a["attributes"]:
        if a["attributes"][k] != b["attributes"][k]:
            diffs[k] = (a["attributes"][k], b["attributes"][k])
    for r in a["relationships"]:
        old = (a["relationships"][r]["data"] or {}).get("id")
        new = (b["relationships"][r]["data"] or {}).get("id")
        if old != new:
            diffs[f"{r}_id"] = (old, new)
    return diffs


exact = 0
content_changed = 0
changed_fields = Counter()
example = None

for key, payloads in groups.items():
    for prev, curr in zip(payloads, payloads[1:]):
        diffs = differences(prev, curr)
        if not diffs:
            exact += 1
        else:
            content_changed += 1
            changed_fields.update(diffs.keys())
            if example is None:
                example = (key, diffs)

print(f"Groups with repeated (vehicle_id, updated_at): {sum(1 for p in groups.values() if len(p) > 1)}")
print(f"Exact duplicates (identical payload): {exact}")
print(f"Same timestamp but different content: {content_changed}")
print("Fields that differ within same-timestamp events:", changed_fields.most_common())

if example:
    (vid, ts), diffs = example
    print(f"\nExample: vehicle {vid} at {ts}")
    for field, (old, new) in diffs.items():
        print(f"  {field}: {old} -> {new}")