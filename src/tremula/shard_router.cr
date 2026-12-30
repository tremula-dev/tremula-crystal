require "sync"
require "pathological"
require "./errors"
require "./dotted_path"

module Tremula
  # Where a path leads: to the slot that holds its ownership root, or to all slots if the
  # path is above the ownership roots.
  struct RouteResult
    getter slot : Int32?
    getter owner_key : String?

    def initialize(@slot : Int32?, @owner_key : String?)
    end

    # Every slot is a shard of its own.
    def shard_id : Int32?
      @slot
    end

    def single_shard? : Bool
      !@slot.nil?
    end

    def self.scatter : RouteResult
      new(nil, nil)
    end
  end

  # Routes path expressions to slots using configurable
  # namespace shard depths.
  #
  # Example:
  # - Default depth is 1: `foo.bar.baz` -> ownership root `foo`
  # - `set_depth("sessions", 2)`: `sessions.abc123.cart[0].qty` -> ownership root `sessions.abc123`
  # - Accessing `sessions` (depth 1 < configured depth 2) returns `RouteResult.scatter`
  #   so reads/deletes can fan out across all shards.
  class ShardRouter
    DEFAULT_SLOTS = 256

    getter slot_count : Int32
    getter default_depth : Int32

    @depth_rules : Hash(Array(String), Int32)
    @rules_snapshot : Array({Array(String), Int32})
    @mutex = Sync::Mutex.new

    def initialize(
      @slot_count : Int32 = DEFAULT_SLOTS,
      @default_depth : Int32 = 1,
      depth_rules : Hash(String, Int32)? = nil,
    )
      raise ArgumentError.new("slot_count must be >= 1") if @slot_count < 1
      raise ArgumentError.new("default_depth must be >= 1") if @default_depth < 1

      @depth_rules = Hash(Array(String), Int32).new
      @rules_snapshot = Array({Array(String), Int32}).new
      depth_rules.try &.each do |prefix, depth|
        set_depth(prefix, depth)
      end
    end

    # Configure shard depth for a namespace prefix (e.g. "sessions" => 2, "tenants.sessions" => 3).
    def set_depth(prefix : String, depth : Int32) : Nil
      keys = parse_rule(prefix, depth)
      @mutex.synchronize do
        @depth_rules[keys] = depth
        rebuild_rules_snapshot!
      end
    end

    private def parse_rule(prefix : String, depth : Int32) : Array(String)
      raise ClientError.new("ERR", "Shard depth must be >= 1") if depth < 1
      segments = Paths.parse(prefix)
      keys = extract_leading_keys(segments)
      if keys.empty? || keys.size != segments.size
        raise InvalidPathError.new("Shard rule prefix must consist of simple key segments: #{prefix.inspect}")
      end
      if depth < keys.size
        raise ClientError.new("ERR", "Shard depth (#{depth}) cannot be smaller than prefix length (#{keys.size})")
      end
      keys
    end

    def remove_depth(prefix : String) : Bool
      segments = Paths.parse(prefix)
      keys = extract_leading_keys(segments)
      @mutex.synchronize do
        removed = !@depth_rules.delete(keys).nil?
        rebuild_rules_snapshot! if removed
        removed
      end
    end

    def rules : Hash(String, Int32)
      @mutex.synchronize do
        result = Hash(String, Int32).new
        @depth_rules.each do |keys, depth|
          result[keys.join(".")] = depth
        end
        result
      end
    end

    # Zero-allocation routing for stack-allocated DottedPath or EncodedPath (KEY_ONLY binary IR).
    # Returns `{slot, target_depth}` or nil when the path must scatter.
    def route_dotted(dp : DottedPath | Pathological::EncodedPath) : {Int32, Int32}?
      return nil if dp.size == 0

      target_depth = depth_for_dotted(dp)
      return nil if dp.size < target_depth

      # FNV-1a 64-bit hash directly over segment bytes separated by '\0' (zero allocations)
      hash = 14695981039346656037_u64
      target_depth.times do |i|
        if i > 0
          hash ^= 0_u64
          hash &*= 1099511628211_u64
        end
        dp.segment_bytes(i).each do |byte|
          hash ^= byte.to_u64
          hash &*= 1099511628211_u64
        end
      end

      slot = (hash % @slot_count.to_u64).to_i32
      {slot, target_depth}
    end

    # Route a parsed path to either a single shard or scatter across all shards.
    # Avoids allocating `Array(String)` and skips allocating `owner_key` when not needed.
    def route(segments : Array(Pathological::PathSegment), need_owner_key : Bool = true) : RouteResult
      n = segments.size
      return RouteResult.scatter if n == 0

      leading_count = 0
      while leading_count < n && segments.unsafe_fetch(leading_count).is_a?(Pathological::KeySegment)
        leading_count &+= 1
      end
      return RouteResult.scatter if leading_count == 0

      target_depth = depth_for_segments(segments, leading_count)
      return RouteResult.scatter if leading_count < target_depth

      # FNV-1a 64-bit hash directly over leading KeySegment bytes separated by '\0'
      hash = 14695981039346656037_u64
      i = 0
      while i < target_depth
        if i > 0
          hash ^= 0_u64
          hash &*= 1099511628211_u64
        end
        segments.unsafe_fetch(i).as(Pathological::KeySegment).key.to_slice.each do |byte|
          hash ^= byte.to_u64
          hash &*= 1099511628211_u64
        end
        i &+= 1
      end
      slot = (hash % @slot_count.to_u64).to_i32

      owner_key = if need_owner_key
                    if target_depth == 1
                      segments.unsafe_fetch(0).as(Pathological::KeySegment).key
                    else
                      String.build do |io|
                        target_depth.times do |j|
                          io << '.' if j > 0
                          io << segments.unsafe_fetch(j).as(Pathological::KeySegment).key
                        end
                      end
                    end
                  else
                    nil
                  end
      RouteResult.new(slot: slot, owner_key: owner_key)
    end

    def route(path : String) : RouteResult
      route(Paths.parse(path))
    end

    # Replaces all rules.
    def rules=(rules : Hash(String, Int32)) : Nil
      parsed = rules.map { |prefix, depth| {parse_rule(prefix, depth), depth} }.to_h
      @mutex.synchronize do
        @depth_rules = parsed
        rebuild_rules_snapshot!
      end
    end

    # Whether `keys` are exactly as many as form an ownership root.
    def owner_root?(keys : Array(String)) : Bool
      keys.size >= depth_for(keys)
    end

    def slot_for(owner_key : String) : Int32
      # FNV-1a 64-bit hash
      hash = 14695981039346656037_u64
      owner_key.each_byte do |byte|
        hash ^= byte.to_u64
        hash &*= 1099511628211_u64
      end
      (hash % @slot_count.to_u64).to_i32
    end

    private def rebuild_rules_snapshot! : Nil
      snap = Array({Array(String), Int32}).new(@depth_rules.size)
      @depth_rules.each { |k, v| snap << {k, v} }
      # Longest prefix first so first match wins without scanning all rules
      snap.sort! { |a, b| b[0].size <=> a[0].size }
      @rules_snapshot = snap
    end

    private def depth_for_dotted(dp : DottedPath | Pathological::EncodedPath) : Int32
      snap = @rules_snapshot
      return @default_depth if snap.empty?

      snap.each do |prefix_keys, depth|
        next if prefix_keys.size > dp.size
        matches = true
        prefix_keys.each_with_index do |pk, idx|
          unless dp.segment_eq?(idx, pk)
            matches = false
            break
          end
        end
        return depth if matches
      end
      @default_depth
    end

    private def depth_for_segments(segments : Array(Pathological::PathSegment), leading_count : Int32) : Int32
      snap = @rules_snapshot
      return @default_depth if snap.empty?

      snap.each do |prefix_keys, depth|
        next if prefix_keys.size > leading_count
        matches = true
        prefix_keys.each_with_index do |pk, idx|
          unless segments.unsafe_fetch(idx).as(Pathological::KeySegment).key == pk
            matches = false
            break
          end
        end
        return depth if matches
      end
      @default_depth
    end

    private def depth_for(leading_keys : Array(String)) : Int32
      # Lock-free read over immutable copy-on-write snapshot
      snap = @rules_snapshot
      return @default_depth if snap.empty?

      snap.each do |prefix_keys, depth|
        next if prefix_keys.size > leading_keys.size
        matches = true
        prefix_keys.each_with_index do |pk, idx|
          if leading_keys[idx] != pk
            matches = false
            break
          end
        end
        return depth if matches
      end
      @default_depth
    end

    private def extract_leading_keys(segments : Array(Pathological::PathSegment)) : Array(String)
      keys = Array(String).new
      segments.each do |seg|
        case seg
        when Pathological::KeySegment
          keys << seg.key
        else
          break
        end
      end
      keys
    end
  end
end
