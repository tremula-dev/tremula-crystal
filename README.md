# Tremula Crystal Client

Official Crystal client and shared protocol/routing core for [Tremula](https://tremula-dev.github.io) (`tremula-dev/tremula`).

Provides:
- `Tremula::Client` — multiplexed binary CBOR client with pipelining, live push subscriptions (`watch`, `stream_follow`, `live_query`), prepared path handles (`"PH"`), and Binary Path IR (`"PI"`).
- `Tremula::ClusterClient` — topology-aware, 1-hop cluster client with automatic slot routing, idempotent write retries (`write_id`), read-your-writes stickiness, and failover recovery.
- Shared core primitives (`Tremula::Value`, `Tremula::Wire`, `Tremula::ShardRouter`, `Tremula::Commands::Schema`, `Tremula::DottedPath`) also depended on by the `tremula` server.

## Installation

Add `tremula` to your `shard.yml`:

```yaml
dependencies:
  tremula:
    github: tremula-dev/tremula-crystal
```

Then run `shards install`.

## Usage

```crystal
require "tremula"

client = Tremula::Client.new("127.0.0.1", 7420)
client.set(
  "sessions.s42",
  {
    "user"  => {"id" => 42, "name" => "Ada"},
    "views" => 0,
    "cart"  => [{"sku" => "pen-9", "qty" => 3}],
  },
  idle_ttl_ms: 30 * 60 * 1000_i64,
)

client.incr("sessions.s42.views")                # => 1
client.get("sessions.s42.cart[?(@.qty > 1)].sku") # => ["pen-9"]
client.close
```

For multi-node clusters:

```crystal
require "tremula"

cluster = Tremula::ClusterClient.new([{"127.0.0.1", 7420}, {"127.0.0.1", 7421}])
cluster.set("sessions.s42.views", 1, consistency: "replicated")
cluster.get("sessions.s42.views") # => 1
cluster.close
```

## License

MIT — see [LICENSE](LICENSE).
