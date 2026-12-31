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
require "./connection_operations"
require "./identified_client"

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
    # Whether the server was asked to end it and hasn't answered yet. Until then, its id is taken.
    #
    # :nodoc:
    property? leaving : Bool = false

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
    include ConnectionOperations

    DEFAULT_PORT = 7420

    # Raised if a request was not sent because the connection is closed, so that it can't
    # have had any effect.
    class NotSentError < IO::Error
    end

    # Raised if a request can't be encoded, after `sent` others were sent.
    private class EncodeError < ::Exception
      getter sent : Int32
      getter reason : ::Exception

      def initialize(@sent : Int32, @reason : ::Exception)
        super(@reason.message)
      end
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

      # Only the first `count` requests were sent. Returns true if all replies to these are there.
      def shorten(count : Int32) : Bool
        @remaining -= @count - count
        @count = count
        @done.send(nil) if @remaining == 0
        @remaining == 0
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

    # This client on behalf of somebody who uses the application, such as `{"user" => 17_i64}`. What that means is
    # up to the gates (see `guides/GATES.md` of the server). It uses the same connection.
    #
    # Raises if there is no identity: a request without one is from the application itself, which may do
    # everything that its token allows.
    #
    # ```
    # client.with_identity(session.user_id).get("orders.17")
    # ```
    def with_identity(identity) : IdentifiedClient
      IdentifiedClient.new(self, ValueHelpers.coerce(identity))
    end

    def close : Nil
      shut_down("Client is closed")
    end

    def closed? : Bool
      @closed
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
        raise ex.is_a?(EncodeError) ? ex.reason : ex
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
    rescue ex : EncodeError
      raise ex.reason
    end

    # Send requests pipelined on the same connection and collect responses in order.
    #
    # Raises the first error. The requests after that one were sent all the same, unless there are more than
    # `MAX_PIPELINE_BATCH`, or one of them can't be encoded. The connection can still be used then.
    def pipeline(requests : Array(Wire::Request)) : Array(Value)
      results = Array(Value).new(requests.size)
      offset = 0
      while offset < requests.size
        count = Math.min(MAX_PIPELINE_BATCH, requests.size - offset)
        begin
          pipeline_batch(requests, offset, count) { |frame| results << unwrap_frame(frame || raise closed_error) }
        rescue ex : NotSentError
          # This is about all of them.
          raise offset == 0 ? ex : closed_error
        end
        offset += count
      end
      results
    end

    # Like `pipeline`, but returns the errors in the places of the results. One that isn't a `ClientError` means that
    # there was no reply: a `NotSentError` if the request can't have had any effect, and otherwise an `IO::Error`.
    # Only raises if a request can't be encoded.
    #
    # :nodoc:
    def pipeline_outcomes(requests : Array(Wire::Request)) : Array(Value | Exception)
      outcomes = Array(Value | Exception).new(requests.size)
      offset = 0
      while offset < requests.size
        count = Math.min(MAX_PIPELINE_BATCH, requests.size - offset)
        begin
          pipeline_batch(requests, offset, count) { |frame| outcomes << outcome_of(frame) }
        rescue ex : NotSentError
          (requests.size - offset).times { outcomes << ex }
          break
        end
        offset += count
      end
      outcomes
    end

    private def outcome_of(frame : Wire::Frame?) : Value | Exception
      return closed_error if frame.nil?
      return Wire::Codec.decode_error(frame.payload) if frame.type.error?
      Wire::Codec.decode_value(frame.payload)
    end

    # Yields the reply to each, or nil if there was none before the connection ended.
    private def pipeline_batch(requests : Array(Wire::Request), offset : Int32, count : Int32, & : Wire::Frame? ->) : Nil
      batch : PipelineBatch? = nil
      id = register(count) { |base_id| @batches << (batch = PipelineBatch.new(base_id, count)) }
      batch = batch.not_nil!
      begin
        write_requests(id, Wire::FrameFlags::None) do |write|
          count.times { |i| write.call(requests.unsafe_fetch(offset + i)) }
        end
      rescue IO::Error
        # There may be replies to those before.
      rescue ex : EncodeError
        # Nobody may get the ids of those that were sent until the replies are there.
        @state_mutex.synchronize { @batches.delete(batch) if ex.sent == 0 || (@batches.includes?(batch) && batch.shorten(ex.sent)) }
        batch.done.receive? if ex.sent > 0
        raise ex.reason
      end
      batch.done.receive?
      batch.frames.each { |frame| yield frame }
    end

    # --- Live Push Subscriptions ---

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
        raise ex.is_a?(EncodeError) ? ex.reason : ex
      end
      sub
    end

    # Returns false if the subscription had already ended.
    def unsubscribe(sub : ClientSubscription) : Bool
      # Once it has ended, its id may belong to another subscription. That goes for a second request about the same one, too.
      return false unless @state_mutex.synchronize { @subscriptions[sub.id]?.same?(sub) && !sub.leaving? && (sub.leaving = true) }

      begin
        was_active = call("unsubscribe", value: sub.id.to_i64).as(Bool)
      rescue ex
        @state_mutex.synchronize { sub.leaving = false }
        raise ex
      end
      # The server sends nothing for this id after that reply, so it can be reused.
      @state_mutex.synchronize { @subscriptions.delete(sub.id) }
      sub.events.close
      was_active
    end

    # --- Auth ---

    def auth(token : String) : Hash(String, Value)
      call("auth", value: token).as(Hash(String, Value))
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
    # What is written always ends with a whole frame, or the connection is closed. Raises an `EncodeError` if
    # a request can't be encoded, and an `IO::Error` if the connection has ended.
    private def write_requests(id : UInt16, flags : Wire::FrameFlags, & : Proc(Wire::Request, Nil) ->) : Nil
      @write_mutex.synchronize do
        @encode_buf.clear
        next_id = id
        encoded = sent = 0
        yield ->(request : Wire::Request) do
          begin
            Wire::Frame.append(@encode_buf, Wire::FrameType::Request, next_id, flags) do |io|
              Wire::Codec.encode_request(request, io)
            end
          rescue ex
            @encode_buf.clear
            @socket.flush if sent > 0
            raise EncodeError.new(sent, ex)
          end
          encoded += 1
          if @encode_buf.pos >= 16_384
            @socket.write(@encode_buf.to_slice[0, @encode_buf.pos])
            @encode_buf.clear
            sent = encoded
          end
          next_id &+= 1 unless next_id == Wire::CONNECTION_ID
          nil
        end
        if @encode_buf.pos > 0
          @socket.write(@encode_buf.to_slice[0, @encode_buf.pos])
          @encode_buf.clear
        end
        @socket.flush
      rescue ex : EncodeError
        raise ex
      rescue ex
        @encode_buf.clear
        # A frame may be half-written, so nothing valid can follow it. TLS has errors of its own for that.
        shut_down(ex.message || "Write failed")
        raise ex.is_a?(IO::Error) ? ex : IO::Error.new(ex.message || "Write failed", cause: ex)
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
        found = @subscriptions[frame.id]?
        @subscriptions.delete(frame.id) if found && frame.flags.end_of_stream? && !found.leaving?
        found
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
