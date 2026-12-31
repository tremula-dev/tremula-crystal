require "sync"
require "socket"
require "openssl"
require "concurrent-tls"
require "./types"
require "./errors"
require "./wire/frame"
require "./wire/codec"
require "./object_mapping"
require "./operations"

module Tremula
  alias TLSSocket = ConcurrentTLS::Socket

  # A push subscription opened by `Client#stream_follow`, `#watch`, or `#live_query`.
  #
  # `events` is closed when the subscription ends. If that happened because this side
  # read too slowly, `lagged?` is true and events were missed.
  class ClientSubscription
    getter id : UInt16
    getter path : String
    getter ack : Value
    getter events : Channel(Value)
    getter? lagged : Bool = false

    def initialize(@id : UInt16, @path : String, @events : Channel(Value))
    end

    def receive : Value
      @events.receive
    end

    # Blocks until the next event arrives, or returns nil once the subscription closes.
    def receive? : Value?
      @events.receive?
    end

    # Returns nil on timeout, and once the subscription has ended.
    def receive?(timeout : Time::Span) : Value?
      select
      when ev = @events.receive?
        ev
      when timeout(timeout)
        nil
      end
    end

    def closed? : Bool
      @events.closed?
    end

    # :nodoc:
    def acknowledge(@ack : Value) : Nil
    end

    # Queues an event without blocking, because the connection's only reader calls
    # this. Returns false if the buffer was full, which ends the subscription.
    #
    # :nodoc:
    def deliver(event : Value) : Bool
      select
      when @events.send(event)
        true
      else
        @lagged = true
        @events.close
        false
      end
    rescue Channel::ClosedError
      true
    end
  end

  # Native multiplexed binary CBOR client for Tremula.
  # A background reader fiber demultiplexes Response, Error, and Push frames by id,
  # so a single connection can follow streams / watch subtrees while concurrently
  # executing normal requests and pipelines.
  class Client
    include Operations

    DEFAULT_PORT = 7420

    # Raised if a request was not sent because the connection is closed, so that it can't
    # have had any effect.
    class NotSentError < IO::Error
    end

    # Longest run of ids a single pipeline batch takes, so that long pipelines leave
    # ids for everything else sharing the connection.
    MAX_PIPELINE_BATCH = 16_384

    # Lightweight waiter for a contiguous range of pipelined ids [base_id, base_id + count).
    # Replaces N per-request Channels and Hash entries with 1 allocation and 1 wakeup.
    private class PipelineBatch
      getter base_id : UInt16
      getter count : Int32
      getter frames : Array(Wire::Frame?)
      getter done : Channel(Nil)
      @remaining : Int32

      def initialize(@base_id : UInt16, @count : Int32)
        @frames = Array(Wire::Frame?).new(@count, nil)
        @remaining = @count
        @done = Channel(Nil).new(1)
      end

      def covers?(id : UInt16) : Bool
        0 <= id.to_i32 - @base_id < @count
      end

      # Stores the frame for an id it `covers?`. Returns true once all have arrived.
      def deliver(frame : Wire::Frame) : Bool
        @frames[frame.id.to_i32 - @base_id] = frame
        @remaining -= 1
        @done.send(nil) if @remaining == 0
        @remaining == 0
      end
    end

    @socket : IO
    @write_mutex = Sync::Mutex.new
    @encode_buf = IO::Memory.new(512)
    # Guards everything below.
    @state_mutex = Sync::Mutex.new
    @channel_pool = Array(Channel(Wire::Frame)).new(16)
    @next_id = 1
    @pending = Hash(UInt16, Channel(Wire::Frame)).new
    @batches = Array(PipelineBatch).new
    @subscriptions = Hash(UInt16, ClientSubscription).new
    @closed = false
    @close_reason : String? = nil

    # `tls_name` is what the certificate of the server has to be for, if that isn't `host`.
    def self.new(
      host : String = "127.0.0.1",
      port : Int32 = DEFAULT_PORT,
      tls : Bool | OpenSSL::SSL::Context::Client = false,
      connect_timeout : Time::Span? = nil,
      tls_name : String? = nil,
    )
      socket = TCPSocket.new(host, port, connect_timeout: connect_timeout)
      socket.sync = false
      socket.tcp_nodelay = true
      return new(socket) unless tls
      # The handshake must not take forever either.
      socket.read_timeout = connect_timeout
      context = tls.is_a?(OpenSSL::SSL::Context::Client) ? tls : OpenSSL::SSL::Context::Client.new
      encrypted = TLSSocket.client(socket, context, tls_name || host)
      socket.read_timeout = nil
      new(encrypted)
    end

    def self.unix(path : String)
      new(UNIXSocket.new(path))
    end

    def initialize(@socket : IO)
      spawn reader_loop
    end

    def close : Nil
      shut_down("Client is closed")
    end

    def closed? : Bool
      @closed
    end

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

    # `forwarded` is for cluster nodes: it stops the receiver from routing the request on.
    # Without a reply within `timeout`, the connection is taken to be broken and closed.
    def call(request : Wire::Request, forwarded : Bool = false, timeout : Time::Span? = nil) : Value
      flags = forwarded ? Wire::FrameFlags::Forwarded : Wire::FrameFlags::None
      reply : Channel(Wire::Frame)? = nil
      id = register(1) do |new_id|
        ch = @channel_pool.pop? || Channel(Wire::Frame).new(1)
        @pending[new_id] = ch
        reply = ch
      end
      ch = reply.not_nil!
      reusable = false
      begin
        write_requests(id, flags, &.call(request))
        frame = timeout ? await(ch, timeout) : await(ch)
        reusable = true
        unwrap_frame(frame)
      rescue ex
        @state_mutex.synchronize { @pending.delete(id) }
        raise ex
      ensure
        if reusable && !ch.closed?
          @state_mutex.synchronize { @channel_pool << ch if @channel_pool.size < 64 }
        end
      end
    end

    # Sends a request without asking for a reply. Failures are not reported.
    def send_no_reply(op : String, path : String? = nil, value : Value = nil, opts : Hash(String, Value)? = nil) : Nil
      raise closed_error if @closed
      request = Wire::Request.new(op: op, path: path, value: value, opts: opts)
      write_requests(Wire::CONNECTION_ID, Wire::FrameFlags::NoReply, &.call(request))
    end

    # Send requests pipelined on the same connection and collect responses in order.
    def pipeline(requests : Array(Wire::Request)) : Array(Value)
      results = Array(Value).new(requests.size)
      offset = 0
      while offset < requests.size
        count = Math.min(MAX_PIPELINE_BATCH, requests.size - offset)
        pipeline_batch(requests, offset, count) { |frame| results << unwrap_frame(frame) }
        offset += count
      end
      results
    end

    private def pipeline_batch(requests : Array(Wire::Request), offset : Int32, count : Int32, & : Wire::Frame ->) : Nil
      batch : PipelineBatch? = nil
      id = register(count) { |base_id| @batches << (batch = PipelineBatch.new(base_id, count)) }
      batch = batch.not_nil!
      begin
        write_requests(id, Wire::FrameFlags::None) do |write|
          count.times { |i| write.call(requests.unsafe_fetch(offset + i)) }
        end
      rescue ex
        # Replies to the requests already sent would be taken for replies to later
        # ones that get the same ids.
        shut_down("Pipeline was interrupted: #{ex.message}")
        raise ex
      end
      await(batch.done)
      batch.frames.each { |frame| yield frame.not_nil! }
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

    # :nodoc:
    def subscribe(request : Wire::Request, buffer_size : Int32 = 64, forwarded : Bool = false) : ClientSubscription
      flags = forwarded ? Wire::FrameFlags::Forwarded : Wire::FrameFlags::None
      reply = Channel(Wire::Frame).new(1)
      events = Channel(Value).new(buffer_size)
      sub : ClientSubscription? = nil
      id = register(1) do |new_id|
        @pending[new_id] = reply
        @subscriptions[new_id] = sub = ClientSubscription.new(new_id, request.path || ".", events)
      end
      sub = sub.not_nil!

      begin
        write_requests(id, flags, &.call(request))
        sub.acknowledge(unwrap_frame(await(reply)))
      rescue ex
        @state_mutex.synchronize do
          @pending.delete(id)
          @subscriptions.delete(id)
        end
        raise ex
      end
      sub
    end

    # Returns false if the subscription had already ended.
    def unsubscribe(sub : ClientSubscription) : Bool
      # Once it has ended, its id may belong to another subscription.
      return false unless @state_mutex.synchronize { @subscriptions[sub.id]? == sub }

      was_active = call("unsubscribe", value: sub.id.to_i64).as(Bool)
      # The server sends nothing for this id after that reply, so it can be reused.
      @state_mutex.synchronize { @subscriptions.delete(sub.id) if @subscriptions[sub.id]? == sub }
      sub.events.close
      was_active
    end

    # --- Auth & Compiled Path Plan Overloads ---

    def auth(token : String) : Hash(String, Value)
      call("auth", value: token).as(Hash(String, Value))
    end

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

    # Finds `count` consecutive ids that nothing is using and yields the first one to
    # record its waiter, all in one step.
    private def register(count : Int32, & : UInt16 ->) : UInt16
      @state_mutex.synchronize do
        raise NotSentError.new(@close_reason || "Connection closed") if @closed
        base = @next_id
        wrapped = false
        loop do
          if base + count - 1 > UInt16::MAX
            raise Error.new("No free request ids on this connection") if wrapped
            wrapped = true
            base = 1
          end
          break unless busy = highest_id_in_use(base, count)
          base = busy + 1
        end
        @next_id = base + count
        yield base.to_u16
        base.to_u16
      end
    end

    # The highest id in use within [base, base + count), if any.
    private def highest_id_in_use(base : Int32, count : Int32) : Int32?
      last = base + count - 1
      highest = nil
      if count == 1
        id = base.to_u16
        highest = base if @pending.has_key?(id) || @subscriptions.has_key?(id)
      else
        {@pending, @subscriptions}.each do |table|
          table.each_key { |used| highest = Math.max(highest || 0, used.to_i32) if base <= used <= last }
        end
      end
      @batches.each do |batch|
        batch_last = batch.base_id.to_i32 + batch.count - 1
        highest = Math.max(highest || 0, batch_last) if batch.base_id <= last && batch_last >= base
      end
      highest
    end

    # Yields a writer that coalesces each request frame into `@encode_buf` with ids
    # counting up from `id` (or fixed at 0), writing in large chunks and flushing once.
    private def write_requests(id : UInt16, flags : Wire::FrameFlags, & : Proc(Wire::Request, Nil) ->) : Nil
      @write_mutex.synchronize do
        @encode_buf.clear
        next_id = id
        yield ->(request : Wire::Request) do
          Wire::Frame.append(@encode_buf, Wire::FrameType::Request, next_id, flags) do |io|
            Wire::Codec.encode_request(request, io)
          end
          if @encode_buf.pos >= 16_384
            @socket.write(@encode_buf.to_slice[0, @encode_buf.pos])
            @encode_buf.clear
          end
          next_id &+= 1 unless next_id == Wire::CONNECTION_ID
          nil
        end
        if @encode_buf.pos > 0
          @socket.write(@encode_buf.to_slice[0, @encode_buf.pos])
          @encode_buf.clear
        end
        @socket.flush
      rescue ex : IO::Error
        @encode_buf.clear
        # A frame may be half-written, so nothing valid can follow it.
        shut_down(ex.message || "Write failed")
        raise ex
      end
    end

    private def await(channel : Channel(T)) : T forall T
      channel.receive
    rescue Channel::ClosedError
      raise closed_error
    end

    private def await(channel : Channel(T), timeout : Time::Span) : T forall T
      select
      when result = channel.receive
        result
      when timeout(timeout)
        shut_down("No reply within #{timeout.total_seconds} seconds")
        raise closed_error
      end
    rescue Channel::ClosedError
      raise closed_error
    end

    private def closed_error : IO::Error
      IO::Error.new(@close_reason || "Connection closed")
    end

    private def shut_down(reason : String) : Nil
      @state_mutex.synchronize do
        return if @closed
        @closed = true
        @close_reason = reason
        @pending.each_value(&.close)
        @pending.clear
        @batches.each(&.done.close)
        @batches.clear
        @subscriptions.each_value(&.events.close)
        @subscriptions.clear
      end
      @socket.close rescue nil
    end

    private def reader_loop : Nil
      reader = Wire::BufferedFrameReader.new(@socket)
      until @closed
        frame = reader.read_frame(copy_payload: true)
        case frame.type
        in .response?, .error?
          if frame.id == Wire::CONNECTION_ID
            shut_down("Server closed the connection: #{Wire::Codec.decode_error(frame.payload).message}")
            return
          end
          deliver_reply(frame)
        in .push?
          deliver_push(frame)
        in .request?
          raise Wire::ProtocolError.new("Unexpected Request frame from server")
        end
      end
    rescue ex
      shut_down(ex.message || "Connection closed")
    end

    private def deliver_reply(frame : Wire::Frame) : Nil
      @state_mutex.synchronize do
        if reply = @pending.delete(frame.id)
          reply.send(frame)
        elsif index = @batches.index(&.covers?(frame.id))
          @batches.delete_at(index) if @batches[index].deliver(frame)
        end
      end
    end

    private def deliver_push(frame : Wire::Frame) : Nil
      sub = @state_mutex.synchronize do
        frame.flags.end_of_stream? ? @subscriptions.delete(frame.id) : @subscriptions[frame.id]?
      end
      return unless sub

      delivered = sub.deliver(Wire::Codec.decode_value(frame.payload))
      if frame.flags.end_of_stream?
        sub.events.close
      elsif !delivered
        # Runs separately because the reply arrives on this fiber.
        spawn { unsubscribe(sub) rescue nil }
      end
    end

    private def unwrap_frame(frame : Wire::Frame) : Value
      raise Wire::Codec.decode_error(frame.payload) if frame.type.error?
      Wire::Codec.decode_value(frame.payload)
    end
  end
end
