"""Popularity totals and category assignment on small Spark data."""

from __future__ import annotations

from batch.popularity import product_popularity, top_by_category, top_global


def test_product_uses_category_with_most_weighted_activity(spark):
    events = spark.createDataFrame(
        [
            (10, 9, "view"),
            (10, 2, "purchase"),
            (10, 9, "view"),
            (11, 8, "cart"),
            (11, 3, "cart"),
            (12, None, "view"),
            (12, None, "purchase"),
        ],
        "product_id long, category_id long, event_type string",
    )
    rows = {r.product_id: r for r in product_popularity(events).collect()}
    assert (rows[10].category_id, rows[10].score) == (2, 7.0)
    assert (rows[11].category_id, rows[11].score) == (3, 6.0)  # tie: smaller ID
    assert (rows[12].category_id, rows[12].score) == (None, 6.0)


def test_global_and_category_lists_keep_their_contract(spark):
    popularity = spark.createDataFrame(
        [(10, 2, 7.0), (11, 2, 7.0), (12, None, 9.0)],
        "product_id long, category_id long, score double",
    )
    assert [(r.product_id, r.rank) for r in top_global(popularity, 2).orderBy("rank").collect()] == [
        (12, 1), (10, 2)
    ]
    assert [(r.product_id, r.rank) for r in top_by_category(popularity, 2).orderBy("rank").collect()] == [
        (10, 1), (11, 2)
    ]
