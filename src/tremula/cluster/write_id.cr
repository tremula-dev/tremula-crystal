require "random/secure"
require "sync"
require "../types"
require "../errors"
require "../wire/codec"

module Tremula
  module Cluster
    # Identifies a write, so that it can be sent again when it isn't known what became of
    # it, without being applied twice.
    #
    # `number` is different for each write of a `session`. Everything before `oldest` has
    # been answered, so nobody will ask for that again.
    record WriteId, session : String, number : Int64, oldest : Int64 do
      MAX_SESSION_BYTES = 64

      def to_value : Value
        [@session, @number, @oldest] of Value
      end

      def self.from_value(value : Value) : WriteId
        session, number, oldest = value.as?(Array(Value)).try { |parts| {parts[0]?, parts[1]?, parts[2]?} if parts.size == 3 } || {nil, nil, nil}
        unless session.is_a?(String) && number.is_a?(Int64) && oldest.is_a?(Int64) && oldest <= number && 0 < session.bytesize <= MAX_SESSION_BYTES
          raise ClientError.new("BADREQUEST", "write_id must be [session, number, oldest unanswered number], with a session of at most #{MAX_SESSION_BYTES} bytes")
        end
        new(session, number, oldest)
      end

      # Takes the id out of a request.
      def self.extract(request : Wire::Request) : {Wire::Request, WriteId?}
        opts = request.opts
        value = opts.try(&.["write_id"]?)
        return {request, nil} if opts.nil? || value.nil?
        opts = opts.reject("write_id")
        {Wire::Request.new(request.op, request.path, request.value, opts.empty? ? nil : opts, request.plan_bytes, request.resolved_segments).by(request.caller), from_value(value)}
      end

      def attach(request : Wire::Request) : Wire::Request
        opts = request.opts.try(&.dup) || Hash(String, Value).new
        opts["write_id"] = to_value
        Wire::Request.new(request.op, request.path, request.value, opts, request.plan_bytes, request.resolved_segments).by(request.caller)
      end
    end

    # Numbers the writes of one session, and knows which haven't been answered.
    class WriteIds
      @number = 0_i64
      # In ascending order.
      @unanswered = Hash(Int64, Nil).new
      @mutex = Sync::Mutex.new

      def initialize(@session : String = Random::Secure.hex(8))
      end

      def take : WriteId
        @mutex.synchronize do
          number = (@number += 1)
          @unanswered[number] = nil
          WriteId.new(@session, number, @unanswered.first_key)
        end
      end

      def answered(id : WriteId) : Nil
        @mutex.synchronize { @unanswered.delete(id.number) }
      end
    end
  end
end
