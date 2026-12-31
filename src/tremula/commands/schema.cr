require "../types"
require "../wire/codec"

module Tremula
  module Commands
    # The request shape of every operation: where the path goes, what the value must
    # be, and which options exist. The server checks requests against this table
    # before executing them, and `guides/PROTOCOL.md` documents the same table.
    module Schema
      enum Kind
        Any
        Text
        Int
        Number
        Bool
        Array
        Map
        Time

        def accepts?(value : Value) : ::Bool
          case self
          in .any?    then true
          in .text?   then value.is_a?(String)
          in .int?    then value.is_a?(Int64)
          in .number? then value.is_a?(Int64 | Float64)
          in .bool?   then value.is_a?(::Bool)
          in .array?  then value.is_a?(::Array(Value))
          in .map?    then value.is_a?(Hash(String, Value))
          in .time?   then value.is_a?(::Time)
          end
        end
      end

      enum Presence
        Forbidden
        Optional
        Required
      end

      record Opt, kind : Kind, required : Bool = false

      record Op,
        path : Presence,
        value : Presence,
        value_kind : Kind,
        opts : Hash(String, Opt),
        batchable : Bool

      OPS = Hash(String, Op).new

      # Options that every data operation has, besides its own.
      COMMON_OPTS = {
        "consistency" => Opt.new(Kind::Text),
        "write_id"    => Opt.new(Kind::Array),
        "params"      => Opt.new(Kind::Array),
      }
      BATCH_ONLY_COMMON_OPTS = {"consistency", "write_id"}

      # Operations that can change data, and those of them that can make it larger.
      GROWING = Set{
        "set", "merge", "incr", "decr", "incr_float", "toggle", "lease.acquire", "list.push", "set.add",
        "stream.add", "stream.group.create", "stream.group.read", "zset.add", "zset.incr",
        "bloom.add", "hll.add", "hll.merge", "ts.add", "bit.set", "bit.op", "call",
      }
      WRITES = GROWING + Set{
        "batch", "flush", "del", "expire", "persist", "touch", "lease.renew", "lease.release", "list.pop",
        "set.rem", "stream.trim", "stream.group.ack", "zset.rem", "zset.pop_min", "zset.pop_max",
      }

      NO_OPTS = Hash(String, Opt).new

      private def self.define(
        name : String,
        path : Presence = :required,
        value : Kind? = nil,
        value_optional : Bool = false,
        opts : Hash(String, Kind)? = nil,
        required : ::Array(String) = [] of String,
        batchable : Bool = false,
      ) : Nil
        OPS[name] = Op.new(
          path: path,
          value: value ? (value_optional ? Presence::Optional : Presence::Required) : Presence::Forbidden,
          value_kind: value || Kind::Any,
          opts: opts ? opts.map { |key, kind| {key, Opt.new(kind, required.includes?(key))} }.to_h : NO_OPTS,
          batchable: batchable
        )
      end

      # Operations on data at a path. These can also run inside a `batch`.
      private def self.data(name : String, value : Kind? = nil, value_optional : Bool = false, opts : Hash(String, Kind)? = nil, required : ::Array(String) = [] of String) : Nil
        define(name, value: value, value_optional: value_optional, opts: opts, required: required, batchable: true)
      end

      # Tree
      data "get"
      data "get_meta"
      data "set", :any, opts: {
        "ttl_ms" => Kind::Int, "idle_ttl_ms" => Kind::Int, "expires_at" => Kind::Time,
        "nx" => Kind::Bool, "xx" => Kind::Bool, "keep_ttl" => Kind::Bool, "if_version" => Kind::Int,
      }
      data "merge", :any, opts: {"ttl_ms" => Kind::Int, "expires_at" => Kind::Time}
      data "del"
      data "exists"
      data "type"
      define "children", path: :optional
      data "incr", :int, value_optional: true
      data "decr", :int, value_optional: true
      data "incr_float", :number
      data "toggle"
      data "expire", opts: {"ttl_ms" => Kind::Int, "idle_ttl_ms" => Kind::Int, "expires_at" => Kind::Time}
      data "persist"
      data "touch"
      data "pttl"
      define "batch", path: :optional, value: :array, opts: {"guards" => Kind::Array}

      # Objects with behaviour. The last part of the path is the method.
      define "call", value: :map, value_optional: true

      # Leases
      data "lease.acquire", :text, opts: {"ttl_ms" => Kind::Int}, required: ["ttl_ms"]
      data "lease.renew", :int, opts: {"ttl_ms" => Kind::Int}, required: ["ttl_ms"]
      data "lease.release", :int

      # Lists and sets
      data "list.push", :array, opts: {"left" => Kind::Bool}
      data "list.pop", opts: {"left" => Kind::Bool}
      data "list.range", opts: {"start" => Kind::Int, "stop" => Kind::Int}
      data "list.len"
      data "set.add", :array
      data "set.rem", :array
      data "set.members"
      data "set.is_member", :any
      data "set.card"

      # Streams
      data "stream.add", :any, value_optional: true, opts: {"id" => Kind::Text, "max_len" => Kind::Int, "max_age_ms" => Kind::Int}
      data "stream.range", opts: {"start" => Kind::Text, "end" => Kind::Text, "count" => Kind::Int}
      data "stream.len"
      data "stream.trim", opts: {"max_len" => Kind::Int, "max_age_ms" => Kind::Int}
      data "stream.group.create", opts: {"group" => Kind::Text, "start" => Kind::Text, "mkstream" => Kind::Bool}, required: ["group"]
      data "stream.group.read", opts: {"group" => Kind::Text, "consumer" => Kind::Text, "count" => Kind::Int}, required: ["group", "consumer"]
      data "stream.group.ack", :array, opts: {"group" => Kind::Text}, required: ["group"]
      data "stream.group.pending", opts: {"group" => Kind::Text, "consumer" => Kind::Text}, required: ["group"]

      # Sorted sets
      data "zset.add", :array
      data "zset.rem", :array
      data "zset.score", :any
      data "zset.rank", :any, opts: {"reverse" => Kind::Bool}
      data "zset.range", opts: {"start" => Kind::Int, "stop" => Kind::Int, "reverse" => Kind::Bool}
      data "zset.range_by_score", opts: {"min" => Kind::Number, "max" => Kind::Number, "limit" => Kind::Int, "reverse" => Kind::Bool}
      data "zset.incr", :any, opts: {"delta" => Kind::Number}, required: ["delta"]
      data "zset.card"
      data "zset.pop_min", opts: {"count" => Kind::Int}
      data "zset.pop_max", opts: {"count" => Kind::Int}

      # Probabilistic types, time series, bitmaps
      data "bloom.add", :array, opts: {"capacity" => Kind::Int, "error_rate" => Kind::Number}
      data "bloom.exists", :any
      data "bloom.info"
      data "hll.add", :array
      data "hll.count"
      data "hll.merge", opts: {"sources" => Kind::Array}, required: ["sources"]
      data "ts.add", :number, opts: {"timestamp_ms" => Kind::Int, "max_age_ms" => Kind::Int, "max_len" => Kind::Int}
      data "ts.range", opts: {"from_ms" => Kind::Int, "to_ms" => Kind::Int}
      data "ts.latest"
      data "ts.aggregate", opts: {"agg" => Kind::Text, "bucket_ms" => Kind::Int, "from_ms" => Kind::Int, "to_ms" => Kind::Int}, required: ["bucket_ms"]
      data "ts.len"
      data "bit.get", opts: {"offset" => Kind::Int}, required: ["offset"]
      data "bit.set", :int, opts: {"offset" => Kind::Int}, required: ["offset"]
      data "bit.count", opts: {"start" => Kind::Int, "end" => Kind::Int}
      data "bit.op", opts: {"op" => Kind::Text, "sources" => Kind::Array}, required: ["op", "sources"]

      # Subscriptions
      define "stream.follow", opts: {"after" => Kind::Text, "node" => Kind::Text}
      define "watch", path: :optional, opts: {"node" => Kind::Text}
      define "live_query", opts: {"node" => Kind::Text}
      define "unsubscribe", path: :forbidden, value: :int

      # Secondary indexes
      define "index.create", opts: {"name" => Kind::Text, "field" => Kind::Text}, required: ["name", "field"]
      define "index.drop", path: :forbidden, opts: {"name" => Kind::Text}, required: ["name"]
      define "index.list", path: :forbidden
      define "index.query", path: :forbidden, value: :any, opts: {"name" => Kind::Text, "include_values" => Kind::Bool}, required: ["name"]

      # Connection and server
      define "ping", path: :forbidden, value: :any, value_optional: true
      define "hello", path: :forbidden, opts: {"token" => Kind::Text}
      define "auth", path: :forbidden, value: :text
      define "path.prepare"
      define "info", path: :forbidden
      define "metrics", path: :forbidden
      define "dbsize", path: :forbidden
      define "flush", path: :forbidden
      define "save", path: :forbidden, opts: {"all" => Kind::Bool}
      define "memory.usage"
      define "memory.stats", path: :forbidden
      define "memory.top", path: :forbidden, opts: {"limit" => Kind::Int}
      define "shard.set_depth", value: :int
      define "shard.del_depth"
      define "shard.rules", path: :forbidden
      define "shard.route"
      define "shard.stats", path: :forbidden

      # Cluster administration
      define "cluster.topology", path: :forbidden
      define "cluster.drain", path: :forbidden, value: :text, value_optional: true
      define "cluster.upgrade", path: :forbidden

      # Asks gates about what is there already. Nodes use `slot` and `after` among each other.
      # The others are for changes of the plugins: which of them, and only what has changed since.
      define "gate.check", path: :optional, opts: {
        "examples" => Kind::Int, "slot" => Kind::Int, "after" => Kind::Text, "plugins" => Kind::Array, "term" => Kind::Int, "since" => Kind::Int,
      }

      # What is attached to objects
      define "plugin.put", path: :forbidden, value: :any
      define "plugin.attach", path: :forbidden, opts: {
        "pattern" => Kind::Text, "name" => Kind::Text, "component" => Kind::Text, "settings" => Kind::Text, "mode" => Kind::Text,
        "instructions" => Kind::Int, "isolated" => Kind::Bool, "former" => Kind::Bool, "force" => Kind::Bool,
      }, required: ["pattern", "name"]
      define "plugin.detach", path: :forbidden, opts: {"pattern" => Kind::Text, "name" => Kind::Text}, required: ["pattern", "name"]
      define "plugin.list", path: :forbidden
      define "plugin.prune", path: :forbidden

      # Between cluster nodes
      define "cluster.scatter", path: :forbidden, value: :array, opts: {
        "slots" => Kind::Array, "ids" => Kind::Array, "epoch" => Kind::Int, "primary" => Kind::Bool,
      }, required: ["epoch"]
      define "cluster.write", path: :forbidden, value: :array, opts: {
        "slot" => Kind::Int, "consistency" => Kind::Text,
      }, required: ["slot", "consistency"]
      define "cluster.relay", path: :forbidden, value: :array, opts: {"to" => Kind::Text}, required: ["to"]
      define "cluster.ping", path: :forbidden, opts: {
        "from" => Kind::Text, "to" => Kind::Text, "epoch" => Kind::Int, "permit" => Kind::Bool, "heard" => Kind::Map,
        "settled" => Kind::Int,
      }, required: ["from", "to", "epoch", "settled", "permit", "heard"]
      define "cluster.prepare", path: :forbidden, opts: {
        "to" => Kind::Text, "epoch" => Kind::Int, "ballot" => Kind::Array, "seal" => Kind::Bool,
      }, required: ["to", "epoch", "ballot"]
      define "cluster.accept", path: :forbidden, value: :any, opts: {
        "to" => Kind::Text, "epoch" => Kind::Int, "ballot" => Kind::Array, "bound" => Kind::Bool,
      }, required: ["to", "epoch", "ballot"]
      define "cluster.manifest", path: :forbidden, value: :any, value_optional: true
      define "replica.append", path: :forbidden, value: :array, opts: {
        "from" => Kind::Text, "epoch" => Kind::Int, "echo" => Kind::Int, "complete" => Kind::Bool,
      }, required: ["from", "epoch", "echo", "complete"]
      define "replica.salvage", path: :forbidden, value: :array, opts: {
        "slot" => Kind::Int, "term" => Kind::Int, "seq" => Kind::Int, "seqs" => Kind::Array,
        "confirmed" => Kind::Int,
      }, required: ["slot", "term", "seq", "seqs"]
      define "replica.load", path: :forbidden, value: :any, opts: {
        "from" => Kind::Text, "slot" => Kind::Int, "term" => Kind::Int, "transfer" => Kind::Int,
        "part" => Kind::Int, "parts" => Kind::Int, "seq" => Kind::Int, "last_term" => Kind::Int, "stored" => Kind::Int,
        "since" => Kind::Int,
      }, required: ["from", "slot", "term", "transfer", "part", "parts", "seq", "last_term", "stored", "since"]

      # Raises unless `request` matches the schema of its operation. A null value or
      # option counts as absent. Requests nested in a `batch` are checked too.
      def self.validate!(request : Wire::Request) : Nil
        op = OPS[request.op]? || raise ClientError.new("UNKNOWNOP", "Unknown operation: #{request.op}")

        check_presence!(request.op, "path", op.path, request.has_path?)
        check_presence!(request.op, "value", op.value, !request.value.nil?)
        unless request.value.nil? || op.value_kind.accepts?(request.value)
          raise bad_request("#{request.op} value must be of kind #{op.value_kind.to_s.downcase}")
        end

        opts = request.opts
        opts.try &.each do |key, value|
          opt = op.opts[key]? ||
                (COMMON_OPTS[key]? if key == "params" && !op.path.forbidden?) ||
                (COMMON_OPTS[key]? if takes_common_opts?(request.op, op)) ||
                raise bad_request("#{request.op} has no option #{key.inspect}")
          unless value.nil? || opt.kind.accepts?(value)
            raise bad_request("#{request.op} option #{key.inspect} must be of kind #{opt.kind.to_s.downcase}")
          end
        end
        op.opts.each do |key, opt|
          if opt.required && opts.try(&.[key]?).nil?
            raise bad_request("#{request.op} requires option #{key.inspect}")
          end
        end

        if opts.try(&.["write_id"]?) && !writes?(request)
          raise bad_request("#{request.op} is not a write, so it can't have a write_id")
        end

        if request.op == "batch"
          request.opts.try(&.["guards"]?).as?(::Array(Value)).try &.each do |guard|
            unless guard.as?(Hash(String, Value)).try(&.["path"]?).is_a?(String)
              raise bad_request("Each guard of a batch must be a map with a path")
            end
          end
          batch_ops(request).each do |nested|
            if nested.opts.try(&.has_key?(Wire::Request::IDENTITY))
              raise bad_request("#{Wire::Request::IDENTITY} applies to a batch as a whole, not to its operations")
            end
            validate!(nested)
            BATCH_ONLY_COMMON_OPTS.each do |key|
              next unless nested.opts.try(&.has_key?(key))
              raise bad_request("#{key} applies to a batch as a whole, not to its operations")
            end
            raise bad_request("#{nested.op} cannot run inside a batch") unless OPS[nested.op].batchable
          end
        end
      end

      def self.takes_common_opts?(name : String, op : Op) : ::Bool
        op.batchable || name.in?("batch", "call", "children", "flush", "index.query")
      end

      def self.writes?(request : Wire::Request) : ::Bool
        WRITES.includes?(request.op)
      end

      def self.grows?(request : Wire::Request) : ::Bool
        return batch_ops(request).any? { |nested| grows?(nested) } if request.op == "batch"
        GROWING.includes?(request.op)
      end

      # Yields every path that has to be in the slot of the request.
      def self.each_path(request : Wire::Request, & : String ->) : Nil
        request.path.try { |path| yield path }
        each_source(request) { |path| yield path }
        return unless request.op == "batch"
        request.opts.try(&.["guards"]?).as?(::Array(Value)).try &.each do |guard|
          yield guard.as(Hash(String, Value))["path"].as(String)
        end
        batch_ops(request).each do |nested|
          nested.path.try { |path| yield path }
          each_source(nested) { |path| yield path }
        end
      end

      # Yields every `{op, path}` the request reads or writes, for authorization.
      def self.each_access(request : Wire::Request, & : String, String? ->) : Nil
        if request.op == "batch"
          batch_ops(request).each do |nested|
            yield nested.op, nested.path
            each_source(nested) { |path| yield "get", path }
          end
          request.opts.try(&.["guards"]?).as?(::Array(Value)).try &.each do |guard|
            yield "get", guard.as?(Hash(String, Value)).try(&.["path"]?).as?(String)
          end
        end
        # A batch without a path is authorized entirely through its contents.
        yield request.op, request.path unless request.op == "batch" && request.path.nil?
        each_source(request) { |path| yield "get", path }
      end

      def self.batch_ops(request : Wire::Request) : ::Array(Wire::Request)
        ops = request.value.as?(::Array(Value)) || raise bad_request("batch value must be an array of requests")
        ops.map { |raw| Wire::Request.from_value(raw) }
      end

      # The path, value, and options columns that `guides/PROTOCOL.md` shows for `op`.
      def self.doc_columns(op : Op) : String
        value = op.value.forbidden? ? "-" : "#{op.value_kind.to_s.downcase}#{"?" if op.value.optional?}"
        opts = op.opts.map { |name, opt| "`#{name}` #{opt.kind.to_s.downcase}#{" (required)" if opt.required}" }
        path = {Presence::Required => "yes", Presence::Optional => "optional", Presence::Forbidden => "-"}[op.path]
        "#{path} | #{value} | #{opts.empty? ? "-" : opts.join(", ")}"
      end

      private def self.each_source(request : Wire::Request, & : String ->) : Nil
        request.opts.try(&.["sources"]?).as?(::Array(Value)).try &.each do |source|
          yield source.as?(String) || raise bad_request("sources must contain only text paths")
        end
      end

      private def self.check_presence!(op : String, field : String, expected : Presence, present : Bool) : Nil
        raise bad_request("#{op} requires a #{field}") if expected.required? && !present
        raise bad_request("#{op} does not take a #{field}") if expected.forbidden? && present
      end

      private def self.bad_request(detail : String) : ClientError
        ClientError.new("BADREQUEST", detail)
      end
    end
  end
end
