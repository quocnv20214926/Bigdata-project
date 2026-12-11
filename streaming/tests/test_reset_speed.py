import fakeredis

from streaming.reset_speed import speed_keys


def test_reset_targets_only_speed_namespace():
    r = fakeredis.FakeRedis(decode_responses=True)
    for key in ("rec:batch:1", "sim:item:2", "pop:global", "rec:rt:1",
                "sim:cooc:2", "rt:cooc:cnt", "trend:global", "user:bought:1"):
        r.set(key, "x")
    keys = set(speed_keys(r))
    assert keys == {"rec:rt:1", "sim:cooc:2", "rt:cooc:cnt", "trend:global", "user:bought:1"}
