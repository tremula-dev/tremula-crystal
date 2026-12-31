require "./operations"

module Tremula
  # What a single connection can do besides `Operations`: compiled paths, and subscriptions.
  #
  # Including types must implement `call(request, forwarded, timeout)` and `subscribe(request, buffer_size)`.
  module ConnectionOperations
    def call(
      op : String,
      path : String? = nil,
      value : Value = nil,
      opts : Hash(String, Value)? = nil,
      forwarded : Bool = false,
    ) : Value
      call(Wire::Request.new(op: op, path: path, value: value, opts: opts), forwarded: forwarded)
    end

    # Sends a command using a pre-compiled `Pathological::Plan` (or raw binary IR /
    # prepared handle `Bytes`) and optional positional parameter values.
    def call(
      op : String,
      plan : Pathological::Plan | Bytes,
      value = nil,
      opts : Hash(String, Value)? = nil,
      params : Array? = nil,
      forwarded : Bool = false,
    ) : Value
      plan_bytes = plan.is_a?(Pathological::Plan) ? plan.to_bytes : plan
      merged_opts = opts
      if params
        merged_opts = merged_opts ? merged_opts.dup : Hash(String, Value).new
        merged_opts["params"] = ValueHelpers.coerce(params)
      end
      call(Wire::Request.new(op: op, value: ValueHelpers.coerce(value), opts: merged_opts, plan_bytes: plan_bytes), forwarded: forwarded)
    end

    # Prepares a path template (string or `Pathological::Plan`) on this connection
    # and returns a compact 6-byte handle (`"PH"`) reusable across subsequent calls.
    def prepare_path(path : String | Pathological::Plan) : Bytes
      req = case path
            in String             then Wire::Request.new("path.prepare", path: path)
            in Pathological::Plan then Wire::Request.new("path.prepare", plan_bytes: path.to_bytes)
            end
      call(req).as(Bytes)
    end

    # --- Live Push Subscriptions ---

    def stream_follow(path : String, after : String = "$", buffer_size : Int32 = 64) : ClientSubscription
      subscribe(Wire::Request.new("stream.follow", path, opts: Hash(String, Value){"after" => after}), buffer_size)
    end

    def watch(path : String = ".", buffer_size : Int32 = 64) : ClientSubscription
      subscribe(Wire::Request.new("watch", path), buffer_size)
    end

    def live_query(query_path : String, buffer_size : Int32 = 64) : ClientSubscription
      subscribe(Wire::Request.new("live_query", query_path), buffer_size)
    end

    # --- Compiled Path Plan Overloads ---

    def get(plan : Pathological::Plan | Bytes, params : Array? = nil, consistency : String? = nil) : Value
      call("get", plan, opts: build_opts(consistency: consistency), params: params)
    end

    def get(plan : Pathological::Plan | Bytes, as type : T.class, params : Array? = nil, consistency : String? = nil) : T? forall T
      value = get(plan, params: params, consistency: consistency)
      return if value.nil?
      ObjectMapper.from_value(value, type)
    end

    def get!(plan : Pathological::Plan | Bytes, as type : T.class, params : Array? = nil, consistency : String? = nil) : T forall T
      value = get(plan, params: params, consistency: consistency)
      raise Error.new("Path not found") if value.nil?
      ObjectMapper.from_value(value, type)
    end

    def set(
      plan : Pathological::Plan | Bytes,
      value,
      params : Array? = nil,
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
      opts = build_opts(ttl_ms: ttl_ms, ttl_s: ttl_s, idle_ttl_ms: idle_ttl_ms, expires_at: expires_at, nx: nx, xx: xx, keep_ttl: keep_ttl, if_version: if_version, consistency: consistency)
      call("set", plan, value: value, opts: opts, params: params).as(Bool)
    end

    def del(plan : Pathological::Plan | Bytes, params : Array? = nil, consistency : String? = nil) : Int64
      call("del", plan, opts: build_opts(consistency: consistency), params: params).as(Int64)
    end

    def exists?(plan : Pathological::Plan | Bytes, params : Array? = nil) : Bool
      call("exists", plan, params: params).as(Bool)
    end

    def incr(plan : Pathological::Plan | Bytes, delta : Int64 = 1_i64, params : Array? = nil, consistency : String? = nil) : Int64
      call("incr", plan, value: delta == 1_i64 ? nil : delta, opts: build_opts(consistency: consistency), params: params).as(Int64)
    end
  end
end
