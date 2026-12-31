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

### Typed Object Mapping (`Crystable::Codable`)

Include `Crystable::Codable` in any struct or class to store and load typed models directly on both `Client` and `ClusterClient` while still performing surgical nested mutations in Tremula:

```crystal
require "tremula"

struct User
  include Crystable::Codable

  @[Crystable::Field(name: "user_id")]
  property id : Int64
  property name : String

  def initialize(@id : Int64, @name : String)
  end
end

struct Session
  include Crystable::Codable

  property user : User
  property views : Int64
  property created_at : Time

  def initialize(@user : User, @views : Int64, @created_at : Time)
  end
end

client = Tremula::Client.new("127.0.0.1", 7420)
client.set("sessions.s1", Session.new(User.new(42_i64, "Ada"), 0_i64, Time.utc))
client.incr("sessions.s1.views") # => 1

session = client.get("sessions.s1", as: Session) # => Session? (nil if missing)
session = client.get!("sessions.s1", as: Session) # raises Tremula::Error if missing
session.views # => 1
client.close
```

On behalf of somebody who uses the application, for clusters with gates that decide about access:

```crystal
ada = client.with_identity({"user" => 17})
ada.get("orders.1") # raises ClientError with the code DENIED if that isn't for them
```

The identity can be anything that CBOR has, and only the gates know what it means. A request without one is from the application
itself, so `with_identity(nil)` raises.

Attaching such a gate, or another component, to objects on all nodes, while they are in use:

```crystal
order = client.plugin_put(File.read("order.wasm").to_slice)
client.plugin_attach("orders.*", "order", order, report: true) # only counts what it would refuse
client.plugin_attach("orders.*", "order", report: false)       # raises if it would refuse what is there already
client.plugin_roll_back("orders.*", "order")
```

## License

MIT — see [LICENSE](LICENSE).
