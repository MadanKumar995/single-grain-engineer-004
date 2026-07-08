"""test_dedup.py — proves the dedup contract: replaying the same event_id N times
yields exactly one accepted write. This is the property the 'zero dup post-dedup'
claim depends on."""
def dedup_write(events):
    seen, accepted = set(), []
    for e in events:
        if e["event_id"] not in seen:
            seen.add(e["event_id"]); accepted.append(e)
    return accepted

def test_idempotent_replay():
    ev = {"event_id": "abc123", "type": "click"}
    stream = [ev]*50 + [{"event_id":"def456","type":"view"}]*3
    out = dedup_write(stream)
    ids = sorted(e["event_id"] for e in out)
    assert ids == ["abc123","def456"], ids
    assert len(out) == 2, len(out)
    print("PASS: 53 delivered (50+3 retries) -> 2 unique writes")

if __name__ == "__main__":
    test_idempotent_replay()
