require "./types"
require "./errors"
require "./wire/codec"
require "./object_mapping"

module Tremula
  # Full convenience operation surface shared by `Client` and `ClusterClient`.
  #
  # Including types must implement:
  # `call(op : String, path : String? = nil, value : Value = nil, opts : Hash(String, Value)? = nil) : Value`
  module Operations
    # --- Connection, Info, Metrics & Admin ---

    def ping(msg : String? = nil) : Value
      call("ping", value: msg)
    end

    def hello : Hash(String, Value)
      call("hello").as(Hash(String, Value))
    end

    def info : Hash(String, Value)
      call("info").as(Hash(String, Value))
    end

    def metrics : Hash(String, Value)
      call("metrics").as(Hash(String, Value))
    end

    def dbsize : Int64
      call("dbsize").as(Int64)
    end

    def memory_usage(path : String) : Int64?
      call("memory.usage", path: path).as?(Int64)
    end

    def memory_stats : Hash(String, Value)
      call("memory.stats").as(Hash(String, Value))
    end

    def memory_top(limit : Int64 = 10_i64) : Array(Value)
      call("memory.top", opts: Hash(String, Value){"limit" => limit}).as(Array(Value))
    end

    def flush(consistency : String? = nil) : Bool
      call("flush", opts: build_opts(consistency: consistency)).as(Bool)
    end

    # Has complete copies of the slots written to the object store, except where nothing has changed.
    # With `all`, also there, and what is damaged is replaced.
    def save(all : Bool = false) : Int64
      call("save", opts: all ? Hash(String, Value){"all" => true} : nil).as(Int64)
    end

    # --- Core Tree / Document Operations ---

    # In a cluster, `consistency` can be "eventual", which allows any replica that is up to
    # date to within a second to reply, or "primary".
    def get(path : String, consistency : String? = nil) : Value
      call("get", path: path, opts: build_opts(consistency: consistency))
    end

    # Reads `path` and decodes it into a `Crystable::Decodable` type `T`, returning
    # `nil` if the path does not exist.
    def get(path : String, as type : T.class, consistency : String? = nil) : T? forall T
      value = get(path, consistency: consistency)
      return if value.nil?
      ObjectMapper.from_value(value, type)
    end

    # Reads `path` and decodes it into a `Crystable::Decodable` type `T`, raising
    # `Tremula::Error` if the path does not exist.
    def get!(path : String, as type : T.class, consistency : String? = nil) : T forall T
      value = get(path, consistency: consistency)
      raise Error.new("Path not found: #{path.inspect}") if value.nil?
      ObjectMapper.from_value(value, type)
    end

    def get_meta(path : String, consistency : String? = nil) : Hash(String, Value)?
      call("get_meta", path: path, opts: build_opts(consistency: consistency)).as?(Hash(String, Value))
    end

    # In a cluster, `consistency` decides what a write waits for: "eventual" for nothing but
    # the primary, "replicated" for all in-sync replicas, "durable" also for the object store.
    # Accepts plain Crystal values (`Hash`, `Array`, `Set`, scalars) as well as `Crystable::Encodable` models.
    def set(
      path : String,
      value,
      ttl_ms : Int64? = nil,
      ttl_s : Int64? = nil,
      idle_ttl_ms : Int64? = nil,
      expires_at : Time? = nil,
      nx : Bool = false,
      xx : Bool = false,
      keep_ttl : Bool = false,
      if_version : Int64? = nil,
      consistency : String? = nil,
    ) : Bool
      opts = build_opts(
        ttl_ms: ttl_ms,
        ttl_s: ttl_s,
        idle_ttl_ms: idle_ttl_ms,
        expires_at: expires_at,
        nx: nx,
        xx: xx,
        keep_ttl: keep_ttl,
        if_version: if_version,
        consistency: consistency,
      )
      call("set", path: path, value: ValueHelpers.coerce(value), opts: opts).as(Bool)
    end

    # Encodes a `Crystable::Encodable` model via `ObjectMapper.to_value` and stores it at `path`.
    def set_model(
      path : String,
      model : Crystable::Encodable,
      ttl_ms : Int64? = nil,
      ttl_s : Int64? = nil,
      idle_ttl_ms : Int64? = nil,
      expires_at : Time? = nil,
      nx : Bool = false,
      xx : Bool = false,
      keep_ttl : Bool = false,
      if_version : Int64? = nil,
      consistency : String? = nil,
    ) : Bool
      opts = build_opts(
        ttl_ms: ttl_ms,
        ttl_s: ttl_s,
        idle_ttl_ms: idle_ttl_ms,
        expires_at: expires_at,
        nx: nx,
        xx: xx,
        keep_ttl: keep_ttl,
        if_version: if_version,
        consistency: consistency,
      )
      call("set", path: path, value: ObjectMapper.to_value(model), opts: opts).as(Bool)
    end

    def merge(
      path : String,
      value,
      ttl_ms : Int64? = nil,
      ttl_s : Int64? = nil,
      expires_at : Time? = nil,
      consistency : String? = nil,
    ) : Bool
      opts = build_opts(ttl_ms: ttl_ms, ttl_s: ttl_s, expires_at: expires_at, consistency: consistency)
      call("merge", path: path, value: ValueHelpers.coerce(value), opts: opts).as(Bool)
    end

    def del(path : String, consistency : String? = nil) : Int64
      call("del", path: path, opts: build_opts(consistency: consistency)).as(Int64)
    end

    def exists?(path : String, consistency : String? = nil) : Bool
      call("exists", path: path, opts: build_opts(consistency: consistency)).as(Bool)
    end

    def type(path : String, consistency : String? = nil) : String
      call("type", path: path, opts: build_opts(consistency: consistency)).as(String)
    end

    def children(path : String = ".", consistency : String? = nil) : Array(String)
      call("children", path: path, opts: build_opts(consistency: consistency)).as(Array(Value)).map(&.as(String))
    end

    def incr(path : String, delta : Int64 = 1_i64, consistency : String? = nil) : Int64
      call("incr", path: path, value: delta == 1_i64 ? nil : delta, opts: build_opts(consistency: consistency)).as(Int64)
    end

    def decr(path : String, delta : Int64 = 1_i64, consistency : String? = nil) : Int64
      call("decr", path: path, value: delta == 1_i64 ? nil : delta, opts: build_opts(consistency: consistency)).as(Int64)
    end

    def incr_float(path : String, delta : Float64, consistency : String? = nil) : Float64
      call("incr_float", path: path, value: delta, opts: build_opts(consistency: consistency)).as(Float64)
    end

    def toggle(path : String, consistency : String? = nil) : Bool
      call("toggle", path: path, opts: build_opts(consistency: consistency)).as(Bool)
    end

    def expire(
      path : String,
      ttl_ms : Int64? = nil,
      ttl_s : Int64? = nil,
      idle_ttl_ms : Int64? = nil,
      expires_at : Time? = nil,
      consistency : String? = nil,
    ) : Bool
      opts = build_opts(ttl_ms: ttl_ms, ttl_s: ttl_s, idle_ttl_ms: idle_ttl_ms, expires_at: expires_at, consistency: consistency)
      call("expire", path: path, opts: opts).as(Bool)
    end

    def persist(path : String, consistency : String? = nil) : Bool
      call("persist", path: path, opts: build_opts(consistency: consistency)).as(Bool)
    end

    def touch(path : String, consistency : String? = nil) : Bool
      call("touch", path: path, opts: build_opts(consistency: consistency)).as(Bool)
    end

    def pttl(path : String, consistency : String? = nil) : Int64
      call("pttl", path: path, opts: build_opts(consistency: consistency)).as(Int64)
    end

    def ttl(path : String, consistency : String? = nil) : Int64
      ms = pttl(path, consistency: consistency)
      ms < 0 ? ms : (ms + 500) // 1000
    end

    # --- Batches & Leases ---

    def batch(
      ops : Array(Wire::Request),
      guards : Array = Array(Hash(String, Value)).new,
      path : String? = nil,
      consistency : String? = nil,
    ) : Hash(String, Value)
      opts = build_opts(consistency: consistency)
      unless guards.empty?
        (opts ||= Hash(String, Value).new)["guards"] = ValueHelpers.coerce(guards)
      end
      call("batch", path: path, value: ops.map(&.to_value.as(Value)), opts: opts).as(Hash(String, Value))
    end

    def lease_acquire(path : String, ttl_ms : Int64, owner : String, consistency : String? = nil) : Hash(String, Value)
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["ttl_ms"] = ttl_ms
      call("lease.acquire", path: path, value: owner, opts: opts).as(Hash(String, Value))
    end

    def lease_renew(path : String, fence : Int64, ttl_ms : Int64, consistency : String? = nil) : Hash(String, Value)
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["ttl_ms"] = ttl_ms
      call("lease.renew", path: path, value: fence, opts: opts).as(Hash(String, Value))
    end

    def lease_release(path : String, fence : Int64, consistency : String? = nil) : Bool
      call("lease.release", path: path, value: fence, opts: build_opts(consistency: consistency)).as(Bool)
    end

    # --- Lists & Sets ---

    def list_push(path : String, values : Array, left : Bool = false, consistency : String? = nil) : Int64
      opts = build_opts(consistency: consistency)
      if left
        (opts ||= Hash(String, Value).new)["left"] = true
      end
      call("list.push", path: path, value: ValueHelpers.coerce(values), opts: opts).as(Int64)
    end

    def list_pop(path : String, left : Bool = false, consistency : String? = nil) : Value
      opts = build_opts(consistency: consistency)
      if left
        (opts ||= Hash(String, Value).new)["left"] = true
      end
      call("list.pop", path: path, opts: opts)
    end

    def list_range(path : String, start : Int64 = 0_i64, stop : Int64 = -1_i64, consistency : String? = nil) : Array(Value)
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["start"] = start
      opts["stop"] = stop
      call("list.range", path: path, opts: opts).as(Array(Value))
    end

    def list_len(path : String, consistency : String? = nil) : Int64
      call("list.len", path: path, opts: build_opts(consistency: consistency)).as(Int64)
    end

    def set_add(path : String, members : Array, consistency : String? = nil) : Int64
      call("set.add", path: path, value: ValueHelpers.coerce(members), opts: build_opts(consistency: consistency)).as(Int64)
    end

    def set_rem(path : String, members : Array, consistency : String? = nil) : Int64
      call("set.rem", path: path, value: ValueHelpers.coerce(members), opts: build_opts(consistency: consistency)).as(Int64)
    end

    def set_members(path : String, consistency : String? = nil) : Set(Value)
      call("set.members", path: path, opts: build_opts(consistency: consistency)).as(Set(Value))
    end

    def set_is_member?(path : String, member, consistency : String? = nil) : Bool
      call("set.is_member", path: path, value: ValueHelpers.coerce(member), opts: build_opts(consistency: consistency)).as(Bool)
    end

    def set_card(path : String, consistency : String? = nil) : Int64
      call("set.card", path: path, opts: build_opts(consistency: consistency)).as(Int64)
    end

    # --- Streams ---

    def stream_add(
      path : String,
      payload,
      max_len : Int64? = nil,
      max_age_ms : Int64? = nil,
      id : String? = nil,
      consistency : String? = nil,
    ) : String
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["max_len"] = max_len if max_len
      opts["max_age_ms"] = max_age_ms if max_age_ms
      opts["id"] = id if id
      call("stream.add", path: path, value: ValueHelpers.coerce(payload), opts: opts.empty? ? nil : opts).as(String)
    end

    def stream_range(
      path : String,
      start : String = "-",
      stop : String = "+",
      count : Int64? = nil,
      consistency : String? = nil,
    ) : Array(Value)
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["start"] = start
      opts["end"] = stop
      opts["count"] = count if count
      call("stream.range", path: path, opts: opts).as(Array(Value))
    end

    def stream_len(path : String, consistency : String? = nil) : Int64
      call("stream.len", path: path, opts: build_opts(consistency: consistency)).as(Int64)
    end

    def stream_trim(
      path : String,
      max_len : Int64? = nil,
      max_age_ms : Int64? = nil,
      consistency : String? = nil,
    ) : Int64
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["max_len"] = max_len if max_len
      opts["max_age_ms"] = max_age_ms if max_age_ms
      call("stream.trim", path: path, opts: opts.empty? ? nil : opts).as(Int64)
    end

    def stream_group_create(
      path : String,
      group : String,
      start : String = "$",
      mkstream : Bool = true,
      consistency : String? = nil,
    ) : Bool
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["group"] = group
      opts["start"] = start
      opts["mkstream"] = false unless mkstream
      call("stream.group.create", path: path, opts: opts).as(Bool)
    end

    def stream_group_read(
      path : String,
      group : String,
      consumer : String,
      count : Int64 = 10_i64,
      consistency : String? = nil,
    ) : Array(Value)
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["group"] = group
      opts["consumer"] = consumer
      opts["count"] = count
      call("stream.group.read", path: path, opts: opts).as(Array(Value))
    end

    def stream_group_ack(
      path : String,
      group : String,
      ids : Array(String),
      consistency : String? = nil,
    ) : Int64
      arr = Array(Value).new(ids.size)
      ids.each { |id| arr << id }
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["group"] = group
      call("stream.group.ack", path: path, value: arr, opts: opts).as(Int64)
    end

    def stream_group_pending(
      path : String,
      group : String,
      consumer : String? = nil,
      consistency : String? = nil,
    ) : Array(Value)
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["group"] = group
      opts["consumer"] = consumer if consumer
      call("stream.group.pending", path: path, opts: opts).as(Array(Value))
    end

    # --- Sorted Sets ---

    def zset_add(path : String, member, score : Float64 | Int, consistency : String? = nil) : Int64
      call("zset.add", path: path, value: [([ValueHelpers.coerce(member), score.to_f64] of Value).as(Value)] of Value, opts: build_opts(consistency: consistency)).as(Int64)
    end

    def zset_add(path : String, entries : Array, consistency : String? = nil) : Int64
      pairs = Array(Value).new(entries.size)
      entries.each do |entry|
        pairs << ([ValueHelpers.coerce(entry[0]), entry[1].to_f64] of Value).as(Value)
      end
      call("zset.add", path: path, value: pairs, opts: build_opts(consistency: consistency)).as(Int64)
    end

    def zset_rem(path : String, members : Array, consistency : String? = nil) : Int64
      call("zset.rem", path: path, value: ValueHelpers.coerce(members), opts: build_opts(consistency: consistency)).as(Int64)
    end

    def zset_score(path : String, member, consistency : String? = nil) : Float64?
      call("zset.score", path: path, value: ValueHelpers.coerce(member), opts: build_opts(consistency: consistency)).as?(Float64)
    end

    def zset_rank(path : String, member, reverse : Bool = false, consistency : String? = nil) : Int64?
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["reverse"] = reverse
      call("zset.rank", path: path, value: ValueHelpers.coerce(member), opts: opts).as?(Int64)
    end

    def zset_range(
      path : String,
      start : Int64 = 0_i64,
      stop : Int64 = -1_i64,
      reverse : Bool = false,
      consistency : String? = nil,
    ) : Array(Value)
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["start"] = start
      opts["stop"] = stop
      opts["reverse"] = reverse
      call("zset.range", path: path, opts: opts).as(Array(Value))
    end

    def zset_range_by_score(
      path : String,
      min : (Float64 | Int)? = nil,
      max : (Float64 | Int)? = nil,
      limit : Int64? = nil,
      reverse : Bool = false,
      consistency : String? = nil,
    ) : Array(Value)
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["min"] = min.to_f64 if min
      opts["max"] = max.to_f64 if max
      opts["limit"] = limit if limit
      opts["reverse"] = true if reverse
      call("zset.range_by_score", path: path, opts: opts.empty? ? nil : opts).as(Array(Value))
    end

    def zset_incr(path : String, member, delta : Float64 | Int, consistency : String? = nil) : Float64
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["delta"] = delta.to_f64
      call("zset.incr", path: path, value: ValueHelpers.coerce(member), opts: opts).as(Float64)
    end

    def zset_card(path : String, consistency : String? = nil) : Int64
      call("zset.card", path: path, opts: build_opts(consistency: consistency)).as(Int64)
    end

    def zset_pop_min(path : String, count : Int64 = 1_i64, consistency : String? = nil) : Array(Value)
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["count"] = count
      call("zset.pop_min", path: path, opts: opts).as(Array(Value))
    end

    def zset_pop_max(path : String, count : Int64 = 1_i64, consistency : String? = nil) : Array(Value)
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["count"] = count
      call("zset.pop_max", path: path, opts: opts).as(Array(Value))
    end

    # --- Bloom, HLL, Time Series, Bitmaps ---

    def bloom_add(
      path : String,
      items : Array,
      capacity : Int64? = nil,
      error_rate : Float64? = nil,
      consistency : String? = nil,
    ) : Int64
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["capacity"] = capacity if capacity
      opts["error_rate"] = error_rate if error_rate
      call("bloom.add", path: path, value: ValueHelpers.coerce(items), opts: opts.empty? ? nil : opts).as(Int64)
    end

    def bloom_add(
      path : String,
      item,
      capacity : Int64? = nil,
      error_rate : Float64? = nil,
      consistency : String? = nil,
    ) : Int64
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["capacity"] = capacity if capacity
      opts["error_rate"] = error_rate if error_rate
      call("bloom.add", path: path, value: [ValueHelpers.coerce(item)] of Value, opts: opts.empty? ? nil : opts).as(Int64)
    end

    def bloom_exists?(path : String, item, consistency : String? = nil) : Bool
      call("bloom.exists", path: path, value: ValueHelpers.coerce(item), opts: build_opts(consistency: consistency)).as(Bool)
    end

    def bloom_info(path : String, consistency : String? = nil) : Hash(String, Value)?
      call("bloom.info", path: path, opts: build_opts(consistency: consistency)).as?(Hash(String, Value))
    end

    def hll_add(path : String, items : Array, consistency : String? = nil) : Bool
      call("hll.add", path: path, value: ValueHelpers.coerce(items), opts: build_opts(consistency: consistency)).as(Bool)
    end

    def hll_count(path : String, consistency : String? = nil) : Int64
      call("hll.count", path: path, opts: build_opts(consistency: consistency)).as(Int64)
    end

    def hll_merge(path : String, sources : Array(String), consistency : String? = nil) : Int64
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["sources"] = sources.map(&.as(Value))
      call("hll.merge", path: path, opts: opts).as(Int64)
    end

    def ts_add(
      path : String,
      value : Float64 | Int,
      timestamp_ms : Int64? = nil,
      max_len : Int64? = nil,
      max_age_ms : Int64? = nil,
      consistency : String? = nil,
    ) : Array(Value)
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["timestamp_ms"] = timestamp_ms if timestamp_ms
      opts["max_len"] = max_len if max_len
      opts["max_age_ms"] = max_age_ms if max_age_ms
      call("ts.add", path: path, value: value.to_f64, opts: opts.empty? ? nil : opts).as(Array(Value))
    end

    def ts_range(
      path : String,
      from_ms : Int64? = nil,
      to_ms : Int64? = nil,
      consistency : String? = nil,
    ) : Array(Value)
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["from_ms"] = from_ms if from_ms
      opts["to_ms"] = to_ms if to_ms
      call("ts.range", path: path, opts: opts.empty? ? nil : opts).as(Array(Value))
    end

    def ts_latest(path : String, consistency : String? = nil) : Array(Value)?
      call("ts.latest", path: path, opts: build_opts(consistency: consistency)).as?(Array(Value))
    end

    def ts_aggregate(
      path : String,
      agg : String,
      bucket_ms : Int64,
      from_ms : Int64? = nil,
      to_ms : Int64? = nil,
      consistency : String? = nil,
    ) : Array(Value)
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["agg"] = agg
      opts["bucket_ms"] = bucket_ms
      opts["from_ms"] = from_ms if from_ms
      opts["to_ms"] = to_ms if to_ms
      call("ts.aggregate", path: path, opts: opts).as(Array(Value))
    end

    def ts_len(path : String, consistency : String? = nil) : Int64
      call("ts.len", path: path, opts: build_opts(consistency: consistency)).as(Int64)
    end

    def bit_set(path : String, offset : Int64, value : Int64, consistency : String? = nil) : Int64
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["offset"] = offset
      call("bit.set", path: path, value: value, opts: opts).as(Int64)
    end

    def bit_get(path : String, offset : Int64, consistency : String? = nil) : Int64
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["offset"] = offset
      call("bit.get", path: path, opts: opts).as(Int64)
    end

    def bit_count(
      path : String,
      start : Int64? = nil,
      stop : Int64? = nil,
      consistency : String? = nil,
    ) : Int64
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["start"] = start if start
      opts["end"] = stop if stop
      call("bit.count", path: path, opts: opts.empty? ? nil : opts).as(Int64)
    end

    def bit_op(path : String, op : String, sources : Array(String), consistency : String? = nil) : Int64
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["op"] = op
      opts["sources"] = sources.map(&.as(Value))
      call("bit.op", path: path, opts: opts).as(Int64)
    end

    # --- Sharding & Topology ---

    def shard_set_depth(prefix : String, depth : Int32) : Bool
      call("shard.set_depth", path: prefix, value: depth.to_i64).as(Bool)
    end

    def shard_del_depth(prefix : String) : Bool
      call("shard.del_depth", path: prefix).as(Bool)
    end

    def shard_route(path : String) : Hash(String, Value)
      call("shard.route", path: path).as(Hash(String, Value))
    end

    def shard_rules : Hash(String, Value)
      call("shard.rules").as(Hash(String, Value))
    end

    def shard_stats : Array(Value)
      call("shard.stats").as(Array(Value))
    end

    # --- Opt-in Secondary Indexes ---

    def index_create(name : String, prefix : String, field : String) : Hash(String, Value)
      call("index.create", path: prefix, opts: Hash(String, Value){
        "name"  => name,
        "field" => field,
      }).as(Hash(String, Value))
    end

    def index_drop(name : String) : Bool
      call("index.drop", opts: Hash(String, Value){"name" => name}).as(Bool)
    end

    def index_list : Array(Value)
      call("index.list").as(Array(Value))
    end

    def index_query(name : String, value, include_values : Bool = false, consistency : String? = nil) : Value
      opts = build_opts(consistency: consistency) || Hash(String, Value).new
      opts["name"] = name
      opts["include_values"] = true if include_values
      call("index.query", value: ValueHelpers.coerce(value), opts: opts)
    end

    # --- Objects ---

    # Has an object do something (see `guides/OBJECTS.md` of the server). `path` ends with the name of the
    # method. Unless `consistency` says something else, this waits until the effects are durable.
    #
    # ```
    # client.call_method("sales.shoes.reserve", {"quantity" => 2_i64})
    # ```
    #
    # Raises `ClientError` with the code `REFUSED` if the method returned an error. Nothing has changed then.
    def call_method(path : String, arguments = nil, consistency : String? = nil) : Value
      call("call", path: path, value: arguments.nil? ? nil : ValueHelpers.coerce(arguments), opts: build_opts(consistency: consistency))
    end

    # Asks the gates whether what is at `path` already would be accepted. Changes nothing.
    def gate_check(path : String = ".", examples : Int32 = 20) : Hash(String, Value)
      call("gate.check", path: path, opts: Hash(String, Value){"examples" => examples.to_i64}).as(Hash(String, Value))
    end

    # --- Plugins ---

    # Uploads a component or its settings. Returns the hash that `plugin_attach` needs.
    def plugin_put(bytes : Bytes) : String
      call("plugin.put", value: bytes).as(Hash(String, Value))["digest"].as(String)
    end

    # Attaches a component to the objects at `pattern`, or replaces the one with the same pattern and name. `component`
    # and `settings` are hashes from `plugin_put`. Everything that isn't given stays as it is, also with a new `component`:
    # its settings, whether it only reports, and its limits. An empty text for `settings` removes them.
    #
    # Returns once all nodes use it. If it validates changes, everything that is there already is checked first. If any
    # of that is refused, this raises `ClientError` with the code `INVALIDDATA` and changes nothing, unless `force` is
    # true. See `guides/GATES.md` of the server for what the result has.
    def plugin_attach(pattern : String, name : String, component : String? = nil, settings : String? = nil, report : Bool? = nil, instructions : Int64? = nil, isolated : Bool? = nil, force : Bool = false) : Hash(String, Value)
      opts = Hash(String, Value){"pattern" => pattern, "name" => name}
      opts["component"] = component if component
      opts["settings"] = settings if settings
      opts["mode"] = report ? "report" : "enforce" unless report.nil?
      opts["instructions"] = instructions if instructions
      opts["isolated"] = isolated unless isolated.nil?
      opts["force"] = true if force
      call("plugin.attach", opts: opts).as(Hash(String, Value))
    end

    # Goes back to the version of a plugin that was there before. Doing it twice leads back again, so this is never
    # repeated by itself once it may have been sent. If it raises something else than an answer of the server, or
    # `TRYAGAIN`, look at `plugin_list` first.
    def plugin_roll_back(pattern : String, name : String, force : Bool = false) : Hash(String, Value)
      opts = Hash(String, Value){"pattern" => pattern, "name" => name, "former" => true}
      opts["force"] = true if force
      call("plugin.attach", opts: opts).as(Hash(String, Value))
    end

    # Removes a plugin. If the connection was lost, and this is repeated, it raises `ClientError` with the code `BADPLUGIN`
    # if the first attempt has worked: there is no such plugin any more then.
    def plugin_detach(pattern : String, name : String) : Hash(String, Value)
      call("plugin.detach", opts: Hash(String, Value){"pattern" => pattern, "name" => name}).as(Hash(String, Value))
    end

    # What is attached, and which nodes can use it.
    def plugin_list : Hash(String, Value)
      call("plugin.list").as(Hash(String, Value))
    end

    # Deletes components and settings that aren't attached, and weren't until the last change. Returns their hashes.
    def plugin_prune : Array(String)
      call("plugin.prune").as(Hash(String, Value))["deleted"].as(Array(Value)).map(&.as(String))
    end

    # --- Cluster Admin ---

    def cluster_topology : Hash(String, Value)
      call("cluster.topology").as(Hash(String, Value))
    end

    # Has a node give all its slots to others: the named one, or the one this is connected
    # to. `cluster_topology` shows how far it has got.
    def cluster_drain(node : String? = nil) : Hash(String, Value)
      call("cluster.drain", value: node).as(Hash(String, Value))
    end

    # Lets the cluster use the newest format that all its nodes know, after an upgrade of all of them.
    def cluster_upgrade : Hash(String, Value)
      call("cluster.upgrade").as(Hash(String, Value))
    end

    private def build_opts(
      ttl_ms : Int64? = nil,
      ttl_s : Int64? = nil,
      idle_ttl_ms : Int64? = nil,
      expires_at : Time? = nil,
      nx : Bool = false,
      xx : Bool = false,
      keep_ttl : Bool = false,
      if_version : Int64? = nil,
      consistency : String? = nil,
    ) : Hash(String, Value)?
      opts = Hash(String, Value).new
      opts["consistency"] = consistency if consistency
      opts["ttl_ms"] = ttl_ms if ttl_ms
      opts["ttl_ms"] = ttl_s * 1000 if ttl_s
      opts["idle_ttl_ms"] = idle_ttl_ms if idle_ttl_ms
      opts["expires_at"] = expires_at if expires_at
      opts["nx"] = true if nx
      opts["xx"] = true if xx
      opts["keep_ttl"] = true if keep_ttl
      opts["if_version"] = if_version if if_version
      opts.empty? ? nil : opts
    end
  end
end
