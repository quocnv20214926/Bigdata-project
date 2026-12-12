# Local Web Shop Demo

Customer web shop: **http://localhost:8000/shop**. The Streamlit dashboard is
now for administrators: **http://localhost:8501**. Both share one SQLite database
in the Docker volume `recsys_web-data`, which stores accounts, carts, simulated
orders and the interaction history.

The storefront's own interface is in Vietnamese (the demo audience); this guide,
like the rest of the repository, is in English.

## Start

From the repository root, in PowerShell:

```powershell
. .\scripts\load-env.ps1
dc up -d --build redis kafka kafka-init streaming api ui
dc ps
```

If Redis has no recommendation data yet, run the data loading, batch and replay
steps of the existing demo guide ([demo-guide.md](demo-guide.md)). The shop opens
without data, but the product and recommendation lists are empty.

## Accounts

Six demo accounts, all with the password `1`:

| Username | User ID in the historical data |
| --- | ---: |
| `demo_512698113` | 512698113 |
| `demo_529147636` | 529147636 |
| `demo_518806322` | 518806322 |
| `demo_555502167` | 555502167 |
| `demo_551316488` | 551316488 |
| `demo_529365373` | 529365373 |

Administrator: `admin` / `1`. Signing in on the shop page as admin redirects to the
dashboard; port 8501 also has its own admin login form. New accounts are created
with the **Create a new account** button (*Tạo tài khoản mới*): username of 3–32 characters, password of at least 6 characters. The demo
usernames are only aliases of existing numeric IDs, not names or passwords from
the REES46 dataset.

## Demo script

1. Choose **Fill in a demo account** (*Điền tài khoản demo*), then **Sign in** (*Đăng nhập*). Look at **For you** (*Dành cho bạn*) and
   **Trending now** (*Đang được quan tâm*).
2. Open **View details** (*Xem chi tiết*) to record a `view`, **Add to cart** (*Thêm vào giỏ*) to record a `cart`,
   then **Simulated purchase** (*Mua mô phỏng*) in the details to record a `purchase`.
3. Look at **Recent activity** (*Hoạt động gần đây*). After a few seconds press **Refresh
   recommendations** (*Làm mới gợi ý*) to see them updated through Kafka → Spark Streaming → Redis.
4. Sign out and create a new account. A new account starts with trending
   recommendations and gets personal ones as it interacts. Cart and purchase are
   simulated: there is no real payment.
5. Sign in as `admin` / `1` to see the technical dashboard as before:
   recommendations, trending, similarity and evaluation.

The backend takes the numeric `user_id` from the login session; the browser cannot
choose an ID when it sends an event. Events are saved in SQLite, then sent to Kafka
with the existing `Event` schema. If Kafka is temporarily unavailable, the event is
kept and sent again with the next interaction.

Because the replayer uses 2019 times, events created on the web are stamped just
after the current Spark event-time clock, for the demo. New accounts get IDs from
2,000,000,000 upwards, within the 32-bit integer limit of Spark ALS. The batch ALS
does not retrain on the new web events by itself; the real-time layer processes
them at once through Kafka and Spark.

The earlier research recommendation endpoints stay open for compatibility. The
password `1` is for a local demo only: do not expose this stack to the Internet.
To keep the accounts, use `dc down` **without `-v`**; `dc down -v` deletes the SQLite
volume together with the Redis and checkpoint volumes.
