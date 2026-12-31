require "sync"
require "../client"
require "../dotted_path"
require "../shard_router"
require "../commands/schema"
require "./clock"
require "./node_info"
require "./write_id"
require "./peer_pool"

module Tremula
  # A client that knows which node has which slot, so that requests don't have to be passed
  # on: writes go to the primary, and ordinary reads to any in-sync copy.
  #
  # Requests that fail because of the state of the cluster are repeated on another node.
  # Writes go on until they are done, and are never applied twice. If a reply takes long, the
  # client asks other nodes whether the one it is waiting for has been replaced.
  class ClusterClient
    # For this long after a write, reads of the same slot go to its primary, because a
    # replica may answer with data that is almost this old.
    READ_YOUR_WRITES_MS = 1500
    ATTEMPTS            =    8
    # When to look after a request that has no reply yet, and how often.
    PATIENCE_MS            =   30
    WATCH_MS               =   10
    MAX_REFRESH_BACKOFF_MS = 1000
    # How long to stay away from a node after a connection to it has failed.
    AVOID_MS = 1000
    # When to ask another node, too, if one doesn't say who has which slot.
    HEDGE = 25.milliseconds

    private OUTSTANDING_SLOTS = 64

    private record Placement, primary : String?, copies : Array(String)

    # Immutable snapshot of cluster routing state published via copy-on-write Atomic so
    # every request routes lock-free.
    private class TopologySnapshot
      getter epoch : Int64
      getter router : ShardRouter
      getter nodes : Hash(String, Cluster::NodeInfo)
      getter node_list : Array(Cluster::NodeInfo)
      getter slots : Array(Placement)
      # Per-slot last-written timestamps updated via lock-free monotonic atomic stores.
      getter written : Slice(Int64)

      def initialize(
        @epoch : Int64,
        @router : ShardRouter,
        @nodes : Hash(String, Cluster::NodeInfo),
        @slots : Array(Placement),
        written : Slice(Int64)? = nil,
      )
        @node_list = @nodes.values
        @written = written || Slice(Int64).new(@slots.size, Int64::MIN // 2)
      end

      @[AlwaysInline]
      def mark_written(slot : Int32, now : Int64) : Nil
        return unless 0 <= slot < @written.size
        Atomic::Ops.store(@written.to_unsafe + slot, now, :monotonic, false)
      end

      @[AlwaysInline]
      def last_written(slot : Int32) : Int64
        return Int64::MIN // 2 unless 0 <= slot < @written.size
        Atomic::Ops.load(@written.to_unsafe + slot, :monotonic, false)
      end
    end

    # Overflow entry when more than `OUTSTANDING_SLOTS` requests are simultaneously in-flight.
    private class Outstanding
      getter node : String
      getter since : Int64 = Cluster.clock

      def initialize(@node : String)
      end
    end

    @snapshot : Atomic(TopologySnapshot)
    @failed : Atomic(Hash(String, Int64)) = Atomic(Hash(String, Int64)).new(Hash(String, Int64).new)
    @has_failed = Atomic(Bool).new(false)
    @mutex = Sync::Mutex.new
    @peers : Cluster::PeerPool
    @run : String = Random::Secure.hex(8)
    @slot_write_ids : Atomic(Array(Cluster::WriteIds?)) = Atomic(Array(Cluster::WriteIds?)).new(Array(Cluster::WriteIds?).new)
    @nil_write_ids : Cluster::WriteIds
    @closed = Atomic(Bool).new(false)

    # Lock-free fixed ring of start timestamps for in-flight requests (0 = empty).
    @slot_since = Slice(Int64).new(OUTSTANDING_SLOTS, 0_i64)
    @slot_cursor = Atomic(UInt32).new(0_u32)
    @in_flight = Atomic(Int32).new(0)
    @outstanding = Set(Outstanding).new
    @watching = Atomic(Bool).new(false)

    # Closed when the refresh that is going on is done.
    @refreshing : Channel(Nil)? = nil

    # `seeds` are the addresses of some nodes. The others are found through them. Writes that
    # aren't done after `write_timeout` raise an error, but may still take effect. Without it,
    # they take until the cluster has done them, or says that it can't.
    def initialize(@seeds : Array({String, Int32}), token : String? = nil, tls : Bool | OpenSSL::SSL::Context::Client = false, @write_timeout : Time::Span? = nil)
      raise ArgumentError.new("ClusterClient requires at least one seed address") if @seeds.empty?
      initial = TopologySnapshot.new(0_i64, ShardRouter.new(1), Hash(String, Cluster::NodeInfo).new, Array(Placement).new)
      @snapshot = Atomic(TopologySnapshot).new(initial)
      @nil_write_ids = Cluster::WriteIds.new("#{@run}.all")
      @peers = Cluster::PeerPool.new(token, tls)
      refresh!
    end

    def self.new(host : String, port : Int32)
      new([{host, port}])
    end

    def epoch : Int64
      @snapshot.get(:acquire).epoch
    end

    def router : ShardRouter
      @snapshot.get(:acquire).router
    end

    # Finds out again which node has which slot.
    def refresh! : Nil
      snap = @snapshot.get(:acquire)
      now = Cluster.clock
      good, bad = snap.node_list.shuffle.partition { |node| !avoid?(node.id, now) }
      candidates = good + bad
      @seeds.each { |host, port| candidates << Cluster::NodeInfo.new("seed #{host}:#{port}", host, host, port) }

      # A node that hangs mustn't keep the others from answering.
      replies = Channel(Value | Exception).new(candidates.size)
      waiting = 0
      error : Exception? = nil
      until candidates.empty? && waiting == 0
        if node = candidates.shift?
          waiting += 1
          ask_for_topology(node, replies)
        end
        select
        when reply = replies.receive
          waiting -= 1
          return apply_topology(reply) if reply.is_a?(Hash(String, Value))
          error = reply.as?(Exception)
        when timeout(candidates.empty? ? 5.seconds : HEDGE)
          break if candidates.empty?
        end
      end
      raise(error || Error.new("Unable to reach any cluster node"))
    end

    private def ask_for_topology(node : Cluster::NodeInfo, replies : Channel(Value | Exception)) : Nil
      spawn { replies.send(topology_of(node)) }
    end

    private def topology_of(node : Cluster::NodeInfo) : Value | Exception
      @peers.get(node).call(Wire::Request.new("cluster.topology"), timeout: 5.seconds)
    rescue ex
      ex
    end

    # Like `refresh!`, but all fibers that need it at the same time share one.
    private def refresh_together : Nil
      current, mine = @mutex.synchronize do
        if current = @refreshing
          {current, false}
        else
          {@refreshing = Channel(Nil).new, true}
        end
      end
      unless mine
        current.receive?
        return
      end
      begin
        refresh!
      rescue IO::Error | Error
        # There will be another attempt.
      ensure
        @mutex.synchronize { @refreshing = nil }
        current.close
      end
    end

    # Sends something to a node. If that turns out to have been replaced, this raises an
    # `IO::Error` instead of waiting for it. Lock-free on the common path.
    private def send_to(node : Cluster::NodeInfo, & : Client -> T) : T forall T
      now = Cluster.clock
      now = 1_i64 if now == 0_i64
      @in_flight.add(1, :relaxed)
      claimed_idx = claim_outstanding_slot(now)
      overflow : Outstanding? = nil
      if claimed_idx < 0
        overflow = Outstanding.new(node.id)
        @mutex.synchronize { @outstanding << overflow }
      end
      ensure_watcher
      begin
        yield @peers.get(node)
      rescue ex : IO::Error
        record_failure(node.id)
        raise ex
      ensure
        if claimed_idx >= 0
          Atomic::Ops.store(@slot_since.to_unsafe + claimed_idx, 0_i64, :monotonic, false)
        elsif entry = overflow
          @mutex.synchronize { @outstanding.delete(entry) }
        end
        @in_flight.sub(1, :relaxed)
      end
    end

    @[AlwaysInline]
    private def claim_outstanding_slot(now : Int64) : Int32
      base = @slot_cursor.add(1_u32, :relaxed)
      4.times do |probe|
        idx = ((base &+ probe.to_u32) & (OUTSTANDING_SLOTS - 1).to_u32).to_i32
        _, ok = Atomic::Ops.cmpxchg(@slot_since.to_unsafe + idx, 0_i64, now, :monotonic, :monotonic)
        return idx if ok
      end
      -1
    end

    @[AlwaysInline]
    private def ensure_watcher : Nil
      return if @watching.get(:acquire)
      _, ok = @watching.compare_and_set(false, true, :acquire_release, :relaxed)
      spawn watch_outstanding if ok
    end

    private def record_failure(node_id : String) : Nil
      now = Cluster.clock
      @mutex.synchronize do
        next_failed = @failed.get(:relaxed).dup
        next_failed[node_id] = now
        @failed.set(next_failed, :release)
        @has_failed.set(true, :release)
      end
    end

    # Runs while there are requests, and a little longer.
    private def watch_outstanding : Nil
      idle = 0
      backoff = WATCH_MS.to_i64
      last_refresh = 0_i64
      loop do
        sleep WATCH_MS.milliseconds
        if @closed.get(:relaxed)
          @watching.set(false, :release)
          return
        end
        if @in_flight.get(:acquire) == 0
          idle += 1
          if idle > 50
            @watching.set(false, :release)
            # Re-arm if a request arrived while we were exiting.
            if @in_flight.get(:acquire) > 0 && @watching.compare_and_set(false, true, :acquire_release, :relaxed)[1]
              idle = 0
              next
            end
            return
          end
          backoff = WATCH_MS.to_i64
          next
        end
        idle = 0
        now = Cluster.clock
        late = false
        ptr = @slot_since.to_unsafe
        OUTSTANDING_SLOTS.times do |i|
          since = Atomic::Ops.load(ptr + i, :monotonic, false)
          if since != 0_i64 && now - since > PATIENCE_MS
            late = true
            break
          end
        end
        unless late
          late = @mutex.synchronize do
            @outstanding.first?.try { |entry| now - entry.since > PATIENCE_MS } || false
          end
        end
        if late
          if now - last_refresh >= backoff
            last_refresh = now
            # This closes the connections to nodes that were replaced.
            refresh_together
            backoff = Math.min(backoff * 2, MAX_REFRESH_BACKOFF_MS.to_i64)
          end
        else
          backoff = WATCH_MS.to_i64
        end
      end
    end

    @[AlwaysInline]
    private def avoid?(id : String, now : Int64) : Bool
      return false unless @has_failed.get(:acquire)
      failed = @failed.get(:acquire)[id]? || return false
      now - failed < AVOID_MS
    end

    # The nodes of the cluster, as this client last saw them.
    def nodes : Array(Cluster::NodeInfo)
      @snapshot.get(:acquire).node_list
    end

    def call(op : String, path : String? = nil, value : Value = nil, opts : Hash(String, Value)? = nil) : Value
      call(Wire::Request.new(op, path, value, opts))
    end

    def call(request : Wire::Request) : Value
      return write(request) if Commands::Schema.writes?(request)
      attempts = 0
      loop do
        attempts += 1
        begin
          snap = @snapshot.get(:acquire)
          slot = slot_of(request, snap.router)
          return send_to(target(snap, request, slot, false), &.call(request))
        rescue ex : ClientError
          raise ex unless ex.code == "TRYAGAIN" && attempts < ATTEMPTS
        rescue ex : IO::Error
          raise ex if attempts >= ATTEMPTS
        end
        try_elsewhere(attempts)
      end
    end

    private def write(request : Wire::Request) : Value
      snap = @snapshot.get(:acquire)
      slot = slot_of(request, snap.router)
      with_ids([request], [slot]) do |identified|
        repeat_until_done do
          cur = @snapshot.get(:acquire)
          cur_slot = cur.router.same?(snap.router) ? slot : slot_of(request, cur.router)
          result = send_to(target(cur, request, cur_slot, true), &.call(identified.first))
          cur.mark_written(cur_slot, Cluster.clock) if cur_slot
          return result
        end
      end
    end

    # Sends the requests to the right nodes at the same time, and returns the results in
    # order. Requests for the same slot are carried out in order.
    def pipeline(requests : Array(Wire::Request)) : Array(Value)
      results = Array(Value).new(requests.size, nil)
      return results if requests.empty?
      snap = @snapshot.get(:acquire)
      slots = Array(Int32?).new(requests.size) { |i| slot_of(requests.unsafe_fetch(i), snap.router) }
      remaining = (0...requests.size).to_a
      with_ids(requests, slots) do |identified|
        repeat_until_done do
          cur = @snapshot.get(:acquire)
          cur_slots = cur.router.same?(snap.router) ? slots : Array(Int32?).new(requests.size) { |i| slot_of(requests.unsafe_fetch(i), cur.router) }
          remaining, error = run_groups(cur, identified, cur_slots, remaining, results)
          raise error if error
        end
      end
      results
    end

    # Runs the requests with the given indices. Returns those that have to be repeated, with
    # the reason.
    private def run_groups(
      snap : TopologySnapshot,
      requests : Array(Wire::Request),
      slots : Array(Int32?),
      indices : Array(Int32),
      results : Array(Value),
    ) : {Array(Int32), Exception?}
      groups = by_target(snap, requests, slots, indices)
      failed = Array(Int32).new
      temporary : Exception? = nil
      final : Exception? = nil

      if groups.size == 1
        # Single-node fast path: avoid spawning a fiber and allocating a Channel.
        single_node, single_group = groups.first
        batch = Array(Wire::Request).new(single_group.size) { |k| requests.unsafe_fetch(single_group.unsafe_fetch(k)) }
        result = run_group(single_node, batch)
        if result.is_a?(Array(Value))
          single_group.each_with_index { |index, i| results[index] = result[i] }
        elsif temporary?(result)
          temporary = result
          failed.concat(single_group)
        else
          final = result
        end
      else
        done = Channel({Array(Int32), Array(Value) | Exception}).new(groups.size)
        groups.each do |node, group|
          batch = Array(Wire::Request).new(group.size) { |k| requests.unsafe_fetch(group.unsafe_fetch(k)) }
          spawn_group(node, group, batch, done)
        end
        groups.size.times do
          group, result = done.receive
          if result.is_a?(Array(Value))
            group.each_with_index { |index, i| results[index] = result[i] }
          elsif temporary?(result)
            temporary = result
            failed.concat(group)
          else
            final = result
          end
        end
      end

      now = Cluster.clock
      indices.each do |i|
        if Commands::Schema.writes?(requests.unsafe_fetch(i))
          if slot = slots.unsafe_fetch(i)
            snap.mark_written(slot, now)
          end
        end
      end
      raise final if final
      {failed.sort!, temporary}
    end

    # Everything for the same slot has to go the same way to stay in order.
    private def by_target(
      snap : TopologySnapshot,
      requests : Array(Wire::Request),
      slots : Array(Int32?),
      indices : Array(Int32),
    ) : Hash(Cluster::NodeInfo, Array(Int32))
      written = Set(Int32?).new
      indices.each do |i|
        if Commands::Schema.writes?(requests.unsafe_fetch(i))
          written << slots.unsafe_fetch(i)
        end
      end
      targets = Hash(Int32?, Cluster::NodeInfo).new
      groups = Hash(Cluster::NodeInfo, Array(Int32)).new
      indices.each do |i|
        slot = slots.unsafe_fetch(i)
        node = if written.includes?(slot)
                 targets[slot] ||= target(snap, requests.unsafe_fetch(i), slot, true)
               else
                 target(snap, requests.unsafe_fetch(i), slot, false)
               end
        (groups[node] ||= Array(Int32).new) << i
      end
      groups
    end

    private def spawn_group(
      node : Cluster::NodeInfo,
      group : Array(Int32),
      batch : Array(Wire::Request),
      done : Channel({Array(Int32), Array(Value) | Exception}),
    ) : Nil
      spawn { done.send({group, run_group(node, batch)}) }
    end

    private def run_group(node : Cluster::NodeInfo, requests : Array(Wire::Request)) : Array(Value) | Exception
      send_to(node, &.pipeline(requests))
    rescue ex
      ex
    end

    # Whether the same request can work later, or on another node.
    private def temporary?(ex : Exception) : Bool
      ex.is_a?(IO::Error) || (ex.is_a?(ClientError) && ex.code == "TRYAGAIN")
    end

    private def repeat_until_done(& : ->) : Nil
      deadline = @write_timeout.try { |span| Cluster.clock + span.total_milliseconds.to_i64 }
      attempts = 0
      loop do
        attempts += 1
        begin
          yield
          return
        rescue ex : ClientError | IO::Error
          raise ex if !temporary?(ex) || @closed.get(:relaxed) || (deadline && Cluster.clock > deadline)
        end
        try_elsewhere(attempts)
      end
    end

    private def try_elsewhere(attempts : Int32) : Nil
      # The first repetition goes to another node, which waits for the next primary if necessary.
      sleep Random.rand(1..Math.min(250, 5 << Math.min(attempts, 6))).milliseconds if attempts > 1
      refresh_together
    end

    # Yields the requests with an id for each write, by which nodes recognise those they have
    # already carried out.
    private def with_ids(requests : Array(Wire::Request), slots : Array(Int32?), & : Array(Wire::Request) ->) : Nil
      taken = Array({Cluster::WriteIds, Cluster::WriteId}).new
      identified = Array(Wire::Request).new(requests.size) do |i|
        request = requests.unsafe_fetch(i)
        if !Commands::Schema.writes?(request) || request.opts.try(&.["write_id"]?)
          request
        else
          ids = write_ids(slots.unsafe_fetch(i))
          id = ids.take
          taken << {ids, id}
          id.attach(request)
        end
      end
      yield identified
    ensure
      taken.try(&.each { |ids, id| ids.answered(id) })
    end

    # Each slot has its own numbers, so that one that has to wait for a new primary doesn't
    # keep the others from forgetting old results. Lock-free on the common path.
    private def write_ids(slot : Int32?) : Cluster::WriteIds
      return @nil_write_ids if slot.nil?
      arr = @slot_write_ids.get(:acquire)
      if slot < arr.size
        if existing = arr.unsafe_fetch(slot)
          return existing
        end
      end
      @mutex.synchronize do
        cur = @slot_write_ids.get(:relaxed)
        if slot < cur.size && (existing = cur.unsafe_fetch(slot))
          return existing
        end
        next_size = Math.max(cur.size, slot + 1)
        next_arr = Array(Cluster::WriteIds?).new(next_size) { |i| i < cur.size ? cur.unsafe_fetch(i) : nil }
        created = Cluster::WriteIds.new("#{@run}.#{slot}")
        next_arr[slot] = created
        @slot_write_ids.set(next_arr, :release)
        created
      end
    end

    def get(path : String, consistency : String? = nil) : Value
      call("get", path, opts: options(consistency))
    end

    def get_meta(path : String, consistency : String? = nil) : Hash(String, Value)?
      call("get_meta", path, opts: options(consistency)).as?(Hash(String, Value))
    end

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
      opts = options(consistency) || Hash(String, Value).new
      opts["ttl_ms"] = ttl_ms if ttl_ms
      opts["ttl_ms"] = ttl_s * 1000 if ttl_s
      opts["idle_ttl_ms"] = idle_ttl_ms if idle_ttl_ms
      opts["expires_at"] = expires_at if expires_at
      opts["nx"] = true if nx
      opts["xx"] = true if xx
      opts["keep_ttl"] = true if keep_ttl
      opts["if_version"] = if_version if if_version
      call("set", path, ValueHelpers.coerce(value), opts.empty? ? nil : opts).as(Bool)
    end

    def merge(path : String, value, ttl_ms : Int64? = nil, ttl_s : Int64? = nil, expires_at : Time? = nil, consistency : String? = nil) : Bool
      opts = options(consistency) || Hash(String, Value).new
      opts["ttl_ms"] = ttl_ms if ttl_ms
      opts["ttl_ms"] = ttl_s * 1000 if ttl_s
      opts["expires_at"] = expires_at if expires_at
      call("merge", path, ValueHelpers.coerce(value), opts.empty? ? nil : opts).as(Bool)
    end

    def incr(path : String, delta : Int64 = 1_i64, consistency : String? = nil) : Int64
      call("incr", path, delta == 1 ? nil : delta, options(consistency)).as(Int64)
    end

    def decr(path : String, delta : Int64 = 1_i64, consistency : String? = nil) : Int64
      call("decr", path, delta == 1 ? nil : delta, options(consistency)).as(Int64)
    end

    def del(path : String, consistency : String? = nil) : Int64
      call("del", path, opts: options(consistency)).as(Int64)
    end

    def exists?(path : String, consistency : String? = nil) : Bool
      call("exists", path, opts: options(consistency)).as(Bool)
    end

    def type(path : String, consistency : String? = nil) : String
      call("type", path, opts: options(consistency)).as(String)
    end

    def children(path : String = ".", consistency : String? = nil) : Array(String)
      call("children", path, opts: options(consistency)).as(Array(Value)).map(&.as(String))
    end

    def expire(path : String, ttl_ms : Int64? = nil, ttl_s : Int64? = nil, idle_ttl_ms : Int64? = nil, expires_at : Time? = nil, consistency : String? = nil) : Bool
      opts = options(consistency) || Hash(String, Value).new
      opts["ttl_ms"] = ttl_ms if ttl_ms
      opts["ttl_ms"] = ttl_s * 1000 if ttl_s
      opts["idle_ttl_ms"] = idle_ttl_ms if idle_ttl_ms
      opts["expires_at"] = expires_at if expires_at
      call("expire", path, opts: opts.empty? ? nil : opts).as(Bool)
    end

    def pttl(path : String, consistency : String? = nil) : Int64
      call("pttl", path, opts: options(consistency)).as(Int64)
    end

    def batch(ops : Array(Wire::Request), guards : Array = Array(Hash(String, Value)).new, path : String? = nil, consistency : String? = nil) : Hash(String, Value)
      opts = options(consistency)
      unless guards.empty?
        (opts ||= Hash(String, Value).new)["guards"] = ValueHelpers.coerce(guards)
      end
      call("batch", path, ops.map(&.to_value.as(Value)), opts).as(Hash(String, Value))
    end

    def lease_acquire(path : String, ttl_ms : Int64, owner : String, consistency : String? = nil) : Hash(String, Value)
      opts = options(consistency) || Hash(String, Value).new
      opts["ttl_ms"] = ttl_ms
      call("lease.acquire", path, owner, opts).as(Hash(String, Value))
    end

    def lease_renew(path : String, fence : Int64, ttl_ms : Int64, consistency : String? = nil) : Hash(String, Value)
      opts = options(consistency) || Hash(String, Value).new
      opts["ttl_ms"] = ttl_ms
      call("lease.renew", path, fence, opts).as(Hash(String, Value))
    end

    def lease_release(path : String, fence : Int64, consistency : String? = nil) : Bool
      call("lease.release", path, fence, options(consistency)).as(Bool)
    end

    def stream_add(path : String, payload, max_len : Int64? = nil, max_age_ms : Int64? = nil, id : String? = nil, consistency : String? = nil) : String
      opts = options(consistency) || Hash(String, Value).new
      opts["max_len"] = max_len if max_len
      opts["max_age_ms"] = max_age_ms if max_age_ms
      opts["id"] = id if id
      call("stream.add", path, ValueHelpers.coerce(payload), opts.empty? ? nil : opts).as(String)
    end

    def stream_range(path : String, start : String = "-", stop : String = "+", count : Int64? = nil, consistency : String? = nil) : Array(Value)
      opts = options(consistency) || Hash(String, Value).new
      opts["start"] = start
      opts["end"] = stop
      opts["count"] = count if count
      call("stream.range", path, opts: opts).as(Array(Value))
    end

    def zset_add(path : String, member, score : Float64 | Int, consistency : String? = nil) : Int64
      call("zset.add", path, [([ValueHelpers.coerce(member), score.to_f64] of Value).as(Value)] of Value, options(consistency)).as(Int64)
    end

    def zset_range(path : String, start : Int64 = 0_i64, stop : Int64 = -1_i64, reverse : Bool = false, consistency : String? = nil) : Array(Value)
      opts = options(consistency) || Hash(String, Value).new
      opts["start"] = start
      opts["stop"] = stop
      opts["reverse"] = reverse
      call("zset.range", path, opts: opts).as(Array(Value))
    end

    def index_create(name : String, prefix : String, field : String) : Hash(String, Value)
      call("index.create", prefix, opts: Hash(String, Value){"name" => name, "field" => field}).as(Hash(String, Value))
    end

    def index_drop(name : String) : Bool
      call("index.drop", value: name).as(Bool)
    end

    def index_query(name : String, value, include_values : Bool = false) : Value
      opts = Hash(String, Value){"name" => name}
      opts["include_values"] = true if include_values
      call("index.query", value: ValueHelpers.coerce(value), opts: opts)
    end

    def close : Nil
      @closed.set(true, :release)
      @peers.close_all
    end

    private def options(consistency : String?) : Hash(String, Value)?
      Hash(String, Value){"consistency" => consistency} if consistency
    end

    private def slot_of(request : Wire::Request, router : ShardRouter) : Int32?
      if (path = request.path) && request.op != "batch"
        if dp = DottedPath.try_parse(path.to_slice)
          return router.route_dotted(dp).try(&.[0])
        end
        return router.route(path).slot
      end
      Commands::Schema.each_path(request) do |p|
        if dp = DottedPath.try_parse(p.to_slice)
          return router.route_dotted(dp).try(&.[0])
        end
        return router.route(p).slot
      end
      nil
    end

    private def target(snap : TopologySnapshot, request : Wire::Request, slot : Int32?, writes : Bool) : Cluster::NodeInfo
      primary_only = writes || request.opts.try(&.["consistency"]?) == "primary"
      now = Cluster.clock
      if slot && (placement = snap.slots[slot]?)
        primary_only ||= now - snap.last_written(slot) < READ_YOUR_WRITES_MS
        id = primary_only ? placement.primary : (placement.copies.sample unless placement.copies.empty?)
        node = snap.nodes[id]? if id
        # Any other node passes the request on.
        return node if node && !avoid?(node.id, now)
      end
      if !@has_failed.get(:acquire)
        return snap.node_list.sample
      end
      good = snap.node_list.reject { |other| avoid?(other.id, now) }
      good.empty? ? snap.node_list.sample : good.sample
    end

    private def apply_topology(topology : Hash(String, Value)) : Nil
      rules = Hash(String, Int32).new
      topology["rules"].as(Hash(String, Value)).each { |prefix, depth| rules[prefix] = depth.as(Int64).to_i32 }
      router = ShardRouter.new(topology["slot_count"].as(Int64).to_i32, topology["default_depth"].as(Int64).to_i32, rules)
      nodes = Hash(String, Cluster::NodeInfo).new
      topology["nodes"].as(Hash(String, Value)).each do |id, value|
        node = Cluster::NodeInfo.from_value(id, value)
        nodes[id] = node unless node.suspended
      end
      slots = topology["slots"].as(Array(Value)).map do |raw|
        slot = raw.as(Hash(String, Value))
        primary = slot["primary"].as(String?)
        copies = slot["in_sync"].as(Array(Value)).map(&.as(String))
        copies << primary if primary
        copies.select! { |id| nodes.has_key?(id) }
        Placement.new(primary, copies)
      end

      @mutex.synchronize do
        cur = @snapshot.get(:relaxed)
        epoch = topology["epoch"].as(Int64)
        return if epoch < cur.epoch || nodes.empty?
        # Preserve per-slot write timestamps if slot count didn't change.
        written = cur.written.size == slots.size ? cur.written : nil
        next_failed = @failed.get(:relaxed).select { |id, _| nodes.has_key?(id) }
        @failed.set(next_failed, :release)
        @has_failed.set(!next_failed.empty?, :release)
        @snapshot.set(TopologySnapshot.new(epoch, router, nodes, slots, written), :release)
      end
      @peers.keep_only(nodes.keys)
    end
  end
end
