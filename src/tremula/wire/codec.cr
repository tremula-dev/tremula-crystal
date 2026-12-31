require "crystable/formats/cbor/reader"
require "crystable/formats/cbor/writer"
require "pathological"
require "../types"
require "../errors"
require "../key_intern"

module Tremula
  module Wire
    # Raised when a payload is not valid under the CBOR profile, or is not a valid
    # request envelope. Framing is intact, so the connection stays usable.
    class DecodeError < ClientError
      def initialize(detail : String)
        super("BADREQUEST", detail)
      end
    end

    # A command request. On the wire it is the positional CBOR array
    # `[op, path?, value?, opts?]` with trailing nulls omitted.
    # `path` may be CBOR text (standard path string) or CBOR bytes (a compiled
    # Pathological Binary IR `"PI"` plan or 6-byte `"PH"` prepared handle).
    struct Request
      # On whose behalf a request is made. Between nodes, it is passed on as an option that they don't
      # accept from anybody else.
      #
      # Without an identity, somebody is the application itself, which gates don't hold up. So one must never get
      # lost: `User` and an identity only exist together, and a request that doesn't say who made it has the
      # caller `UNKNOWN`, who may do nothing that gates have to do with.
      #
      # A reference, because requests are copied often. Never changes.
      class Caller
        enum Kind : UInt8
          # Nobody has said.
          Unknown
          # The application, which hasn't named a user.
          Application
          # Somebody who uses the application.
          User
          # The cluster itself, for example to free memory.
          Internal
          # The cluster, which makes up for writes that were accepted before.
          Repair
        end

        getter kind : Kind
        # The name of the token that the client has authenticated with.
        getter token : String?
        # Who the application says that this is. Only it knows what that means.
        getter identity : Value

        protected def initialize(@kind : Kind, @token : String? = nil, @identity : Value = nil)
          raise ArgumentError.new("Only users have an identity, and all of them do") unless @kind.user? == !@identity.nil?
        end

        UNKNOWN  = new(Kind::Unknown)
        INTERNAL = new(Kind::Internal)
        REPAIR   = new(Kind::Repair)
        # Without a token.
        private APPLICATION = new(Kind::Application)

        # The name of the option.
        OPTION = "caller"

        def self.application(token : String? = nil) : Caller
          token ? new(Kind::Application, token) : APPLICATION
        end

        # Raises if there is no identity, because that would be the application.
        def self.user(identity : Value, token : String? = nil) : Caller
          new(Kind::User, token, identity)
        end

        delegate unknown?, application?, user?, internal?, repair?, to: @kind

        def_equals_and_hash @kind, @token, @identity

        def to_value : Value
          [@kind.value.to_i64, @token, @identity] of Value
        end

        def self.from_value(value : Value) : Caller
          parts = value.as?(Array(Value))
          kind, token, identity = parts[0], parts[1], parts[2] if parts && parts.size == 3
          kind = kind.as?(Int64).try { |number| Kind.from_value?(number) }
          raise DecodeError.new("Invalid caller") unless kind && token.is_a?(String?) && kind.user? == !identity.nil?
          new(kind, token, identity)
        end
      end

      # The option by which an application says on whose behalf it does something.
      IDENTITY = "identity"

      getter op : String
      getter path : String?
      getter value : Value
      getter opts : Hash(String, Value)?
      getter plan_bytes : Bytes?
      getter resolved_segments : Array(Pathological::PathSegment)?
      getter raw_payload : Bytes?

      # Not part of what is sent, and has to be handed on when a request is replaced by another one.
      def caller : Caller
        @caller || Caller::UNKNOWN
      end

      @caller : Caller? = nil

      def initialize(
        @op : String,
        @path : String? = nil,
        @value : Value = nil,
        @opts : Hash(String, Value)? = nil,
        @plan_bytes : Bytes? = nil,
        @resolved_segments : Array(Pathological::PathSegment)? = nil,
        @raw_payload : Bytes? = nil,
      )
      end

      def by(caller : Caller) : Request
        copy = self
        copy.caller = caller
        copy
      end

      protected def caller=(@caller : Caller)
      end

      # The same on behalf of a user of the application. Raises if there is no identity: without one, the
      # application could do everything. If the request has one already, that is an error, or replaced with `replace`.
      def with_identity(identity : Value, replace : Bool = false) : Request
        raise ArgumentError.new("An identity can't be nil. Without one, a request is from the application itself") if identity.nil?
        raise ArgumentError.new("The request has an identity already") if !replace && @opts.try(&.has_key?(IDENTITY))
        opts = @opts.try(&.dup) || Hash(String, Value).new
        opts[IDENTITY] = identity
        Request.new(@op, @path, @value, opts, @plan_bytes, @resolved_segments).by(caller)
      end

      def has_path? : Bool
        !@path.nil? || !@plan_bytes.nil?
      end

      # Number of array elements left once trailing nulls are dropped.
      def arity : Int32
        return 4 if @opts
        return 3 unless @value.nil?
        has_path? ? 2 : 1
      end

      # The envelope as a plain value, for nesting inside another request.
      def to_value : Array(Value)
        path_val : Value = @plan_bytes || @path
        elements = [@op, path_val, @value, @opts] of Value
        elements.truncate(0, arity)
      end

      def self.from_value(val : Value) : Request
        elements = val.as?(Array(Value)) || raise DecodeError.new("Request must be an array [op, path?, value?, opts?]")
        raise DecodeError.new("Request must have 1 to 4 elements, got #{elements.size}") unless 1 <= elements.size <= 4
        op = elements[0].as?(String) || raise DecodeError.new("Request op must be text")
        raw_path = elements[1]?
        path : String? = nil
        plan_bytes : Bytes? = nil
        case raw_path
        when String then path = raw_path
        when Bytes  then plan_bytes = raw_path
        when Nil    then nil
        else             raise DecodeError.new("Request path must be text, binary path plan, or null")
        end
        opts = elements[3]?
        raise DecodeError.new("Request opts must be a map or null") unless opts.is_a?(Hash(String, Value)?)
        new(op: op, path: path, value: elements[2]?, opts: opts, plan_bytes: plan_bytes)
      end
    end

    # Zero-allocation decoded request view holding a raw Bytes slice for `path`
    # directly into the frame buffer. Avoids `String.new(path)` on fast-path GET/INCR.
    struct RawRequest
      enum PathKind : UInt8
        None
        Text
        Binary
      end

      getter op : String
      getter path_bytes : Bytes?
      getter path_kind : PathKind
      getter value : Value
      getter raw_value_bytes : Bytes?
      getter? raw_value_is_string : Bool
      getter raw_cbor_value : Bytes?
      getter opts : Hash(String, Value)?
      getter stream_max_len : Int64?
      getter stream_max_age_ms : Int64?
      getter? has_stream_opts : Bool

      def initialize(
        @op,
        @path_bytes = nil,
        @value = nil,
        @opts = nil,
        @path_kind = PathKind::None,
        @raw_value_bytes = nil,
        @raw_value_is_string = false,
        @raw_cbor_value = nil,
        @stream_max_len = nil,
        @stream_max_age_ms = nil,
        @has_stream_opts = false,
      )
      end

      def has_value? : Bool
        !@value.nil? || !@raw_value_bytes.nil? || !@raw_cbor_value.nil?
      end

      def to_request(raw_payload : Bytes? = nil) : Request
        val = if rv = @raw_value_bytes
                @raw_value_is_string ? String.new(rv).as(Value) : rv.dup.as(Value)
              elsif cbor = @raw_cbor_value
                Codec.decode_value(cbor, Codec::MAX_REQUEST_DEPTH)
              else
                @value
              end
        opts = @opts
        if @has_stream_opts && opts.nil?
          h = Hash(String, Value).new(initial_capacity: 2)
          h["max_len"] = @stream_max_len.not_nil! if @stream_max_len
          h["max_age_ms"] = @stream_max_age_ms.not_nil! if @stream_max_age_ms
          opts = h
        end
        case @path_kind
        when .text?
          Request.new(op: @op, path: String.new(@path_bytes.not_nil!), value: val, opts: opts, raw_payload: raw_payload)
        when .binary?
          Request.new(op: @op, plan_bytes: @path_bytes.not_nil!.dup, value: val, opts: opts, raw_payload: raw_payload)
        else
          Request.new(op: @op, value: val, opts: opts, raw_payload: raw_payload)
        end
      end
    end

    # Stack-allocated, zero-heap-allocation binary CBOR reader backed by `Crystable::CBOR::Reader`.
    alias SliceReader = ::Crystable::CBOR::Reader

    # Codec for the RFC 8949 CBOR profile defined in guides/PROTOCOL.md, built on
    # `Crystable::CBOR::Reader` and `Crystable::CBOR::Writer` for zero-alloc envelope/key decoding.
    module Codec
      MAX_REQUEST_DEPTH    =  128
      MAX_DEPTH            = 1024
      MAX_INITIAL_CAPACITY = 1024

      TAG_DATETIME = ::Crystable::CBOR::TAG_DATETIME
      TAG_EPOCH    = ::Crystable::CBOR::TAG_EPOCH
      TAG_SET      = ::Crystable::CBOR::TAG_SET

      MAJOR_UINT   = ::Crystable::CBOR::MAJOR_UINT
      MAJOR_NEGINT = ::Crystable::CBOR::MAJOR_NEGINT
      MAJOR_BYTES  = ::Crystable::CBOR::MAJOR_BYTES
      MAJOR_TEXT   = ::Crystable::CBOR::MAJOR_TEXT
      MAJOR_ARRAY  = ::Crystable::CBOR::MAJOR_ARRAY
      MAJOR_MAP    = ::Crystable::CBOR::MAJOR_MAP
      MAJOR_TAG    = ::Crystable::CBOR::MAJOR_TAG
      MAJOR_SIMPLE = ::Crystable::CBOR::MAJOR_SIMPLE

      SIMPLE_FALSE     = ::Crystable::CBOR::SIMPLE_FALSE
      SIMPLE_TRUE      = ::Crystable::CBOR::SIMPLE_TRUE
      SIMPLE_NULL      = ::Crystable::CBOR::SIMPLE_NULL
      SIMPLE_UNDEFINED = ::Crystable::CBOR::SIMPLE_UNDEFINED
      SIMPLE_F16       = ::Crystable::CBOR::SIMPLE_F16
      SIMPLE_F32       = ::Crystable::CBOR::SIMPLE_F32
      SIMPLE_F64       = ::Crystable::CBOR::SIMPLE_F64

      def self.encode_value(value : Value) : Bytes
        io = IO::Memory.new
        encode_value(value, io)
        io.to_slice
      end

      def self.encode_value(value : Value, io : IO) : Nil
        write_value(io, value)
      end

      # Encodes a stream ID (`"<timestamp_ms>-<seq>"`) directly as CBOR text
      # using a stack buffer, avoiding a heap String allocation per `stream.add`.
      def self.encode_stream_id(timestamp_ms : Int64, seq : UInt32, io : IO) : Nil
        buf = uninitialized UInt8[36]
        pos = 36
        v = seq
        loop do
          pos -= 1
          buf[pos] = ('0'.ord + (v % 10)).to_u8
          v //= 10
          break if v == 0
        end
        pos -= 1
        buf[pos] = '-'.ord.to_u8
        neg = timestamp_ms < 0
        t = neg ? (0_u64 &- timestamp_ms.to_u64) : timestamp_ms.to_u64
        loop do
          pos -= 1
          buf[pos] = ('0'.ord + (t % 10)).to_u8
          t //= 10
          break if t == 0
        end
        if neg
          pos -= 1
          buf[pos] = '-'.ord.to_u8
        end
        len = 36 - pos
        ::Crystable::CBOR::Writer.new(io).write_text(buf.to_slice[pos, len])
      end

      def self.decode_value(bytes : Bytes, max_depth : Int32 = MAX_DEPTH) : Value
        reader = SliceReader.new(bytes)
        value = read_value(pointerof(reader), max_depth)
        reject_trailing!(reader)
        value
      rescue ex : ::Crystable::CBOR::DecodeError
        raise DecodeError.new(ex.message || "Malformed CBOR payload")
      end

      def self.encode_request(request : Request) : Bytes
        io = IO::Memory.new(64)
        encode_request(request, io)
        io.to_slice
      end

      # Encodes a Request without allocating an intermediate Array.
      def self.encode_request(request : Request, io : IO) : Nil
        arity = request.arity
        w = ::Crystable::CBOR::Writer.new(io)
        w.write_array_header(arity)
        w.write_text(request.op)
        if arity > 1
          if pb = request.plan_bytes
            write_value(io, pb)
          else
            write_value(io, request.path)
          end
        end
        write_value(io, request.value) if arity > 2
        write_value(io, request.opts) if arity > 3
      end

      # Decodes a Request with zero heap String allocations for a known `op` or `path`.
      def self.decode_raw_request(bytes : Bytes) : RawRequest
        reader = SliceReader.new(bytes)
        r = pointerof(reader)

        initial = r.value.read_byte
        unless (initial >> 5) == MAJOR_ARRAY
          raise DecodeError.new("Request must be an array [op, path?, value?, opts?]")
        end
        arity = r.value.read_arg(initial & 0x1f_u8)
        raise DecodeError.new("Request must have 1 to 4 elements, got #{arity}") unless 1 <= arity <= 4
        raise DecodeError.new("Truncated CBOR payload") if arity > r.value.remaining
        r.value.reserve(arity.to_i32)

        r.value.unreserve(1)
        op = intern_op(r.value.read_text_slice)
        max_depth = op.starts_with?("cluster.") ? MAX_DEPTH : MAX_REQUEST_DEPTH
        path_kind = RawRequest::PathKind::None
        path_bytes : Bytes? = nil
        if arity > 1
          r.value.unreserve(1)
          path_kind, path_bytes = read_optional_path(r)
        end
        value : Value = nil
        raw_val_bytes : Bytes? = nil
        raw_val_is_str = false
        raw_cbor_val : Bytes? = nil
        if arity > 2
          r.value.unreserve(1)
          if op == "set" && arity == 3
            raw_val_bytes, raw_val_is_str, value, raw_cbor_val = read_set_value(r, max_depth)
          else
            value = read_value(r, max_depth)
          end
        end
        opts : Value = nil
        stream_max_len : Int64? = nil
        stream_max_age_ms : Int64? = nil
        has_stream_opts = false
        if arity > 3
          r.value.unreserve(1)
          if op == "stream.add"
            opts, stream_max_len, stream_max_age_ms, has_stream_opts = read_stream_add_opts(r, max_depth)
          else
            opts = read_value(r, max_depth)
          end
        end
        raise DecodeError.new("Request opts must be a map or null") unless opts.is_a?(Hash(String, Value)?)
        reject_trailing!(reader)

        RawRequest.new(
          op: op,
          path_bytes: path_bytes,
          value: value,
          opts: opts,
          path_kind: path_kind,
          raw_value_bytes: raw_val_bytes,
          raw_value_is_string: raw_val_is_str,
          raw_cbor_value: raw_cbor_val,
          stream_max_len: stream_max_len,
          stream_max_age_ms: stream_max_age_ms,
          has_stream_opts: has_stream_opts,
        )
      rescue ex : ::Crystable::CBOR::DecodeError
        raise DecodeError.new(ex.message || "Malformed CBOR payload")
      end

      def self.decode_request(bytes : Bytes) : Request
        decode_raw_request(bytes).to_request
      end

      def self.encode_error(error : ClientError) : Bytes
        io = IO::Memory.new(64)
        encode_error(error, io)
        io.to_slice
      end

      def self.encode_error(error : ClientError, io : IO) : Nil
        w = ::Crystable::CBOR::Writer.new(io)
        w.write_map_header(2)
        w.write_text("code")
        w.write_text(error.code)
        w.write_text("message")
        w.write_text(error.detail)
      end

      def self.decode_error(bytes : Bytes) : ClientError
        val = decode_value(bytes)
        if map = val.as?(Hash(String, Value))
          code = map["code"]?.as?(String) || "ERR"
          msg = map["message"]?.as?(String) || "Unknown error"
          ClientError.new(code, msg)
        else
          ClientError.new("ERR", val.to_s)
        end
      end

      # Returns a static compile-time String literal for hot op names (zero heap alloc).
      private def self.intern_op(slice : Bytes) : String
        case slice.bytesize
        when 3
          return "get" if slice == "get".to_slice
          return "set" if slice == "set".to_slice
          return "del" if slice == "del".to_slice
        when 4
          return "incr" if slice == "incr".to_slice
          return "decr" if slice == "decr".to_slice
          return "ping" if slice == "ping".to_slice
          return "pttl" if slice == "pttl".to_slice
          return "type" if slice == "type".to_slice
        when 5
          return "merge" if slice == "merge".to_slice
          return "batch" if slice == "batch".to_slice
          return "watch" if slice == "watch".to_slice
          return "hello" if slice == "hello".to_slice
        when 6
          return "exists" if slice == "exists".to_slice
          return "expire" if slice == "expire".to_slice
          return "toggle" if slice == "toggle".to_slice
        when 8
          return "get_meta" if slice == "get_meta".to_slice
          return "zset.add" if slice == "zset.add".to_slice
          return "children" if slice == "children".to_slice
        when 10
          return "stream.add" if slice == "stream.add".to_slice
        end
        String.new(slice)
      end

      # Zero-allocation parser for `stream.add` opts maps containing only `max_len` and/or
      # `max_age_ms` integer keys. Falls back to `read_value` for any other keys or types.
      private def self.read_stream_add_opts(r : Pointer(SliceReader), max_depth : Int32) : {Value, Int64?, Int64?, Bool}
        saved = r.value
        initial = r.value.read_byte
        return {nil, nil, nil, false} if initial == SIMPLE_NULL
        if (initial >> 5) == MAJOR_MAP
          count = r.value.read_arg(initial & 0x1f_u8)
          if count <= 2
            max_len : Int64? = nil
            max_age_ms : Int64? = nil
            matched = true
            count.times do
              k_init = r.value.read_byte
              unless (k_init >> 5) == MAJOR_TEXT
                matched = false
                break
              end
              k_len = r.value.read_length(k_init & 0x1f_u8)
              k_slice = r.value.read_slice(k_len)
              is_len = k_slice == "max_len".to_slice
              is_age = !is_len && k_slice == "max_age_ms".to_slice
              unless is_len || is_age
                matched = false
                break
              end
              v_init = r.value.read_byte
              v_major = v_init >> 5
              v_info = v_init & 0x1f_u8
              int_val : Int64? = case v_major
              when MAJOR_UINT
                u = r.value.read_arg(v_info)
                u <= Int64::MAX.to_u64 ? u.to_i64 : nil
              when MAJOR_NEGINT
                u = r.value.read_arg(v_info)
                u <= Int64::MAX.to_u64 ? (-1_i64 - u.to_i64) : nil
              end
              unless int_val
                matched = false
                break
              end
              if is_len
                max_len = int_val
              else
                max_age_ms = int_val
              end
            end
            return {nil, max_len, max_age_ms, true} if matched
          end
        end
        r.value = saved
        {read_value(r, max_depth), nil, nil, false}
      end

      # --- Encoder (delegates to Crystable::CBOR::Writer) ---

      private def self.write_value(io : IO, value : Value) : Nil
        w = ::Crystable::CBOR::Writer.new(io)
        case value
        when Nil     then w.write_nil
        when Bool    then w.write_bool(value)
        when Int64   then w.write_int(value)
        when Float64 then w.write_float64(value)
        when String  then w.write_text(value)
        when Bytes   then w.write_bytes(value)
        when Time    then w.write_datetime(value)
        when Array(Value)
          w.write_array_header(value.size)
          value.each { |item| write_value(io, item) }
        when Hash(String, Value)
          w.write_map_header(value.size)
          value.each do |k, v|
            w.write_text(k)
            write_value(io, v)
          end
        when Set(Value)
          w.write_set_header(value.size)
          value.each { |item| write_value(io, item) }
        end
      end

      @[AlwaysInline]
      def self.write_text(io : IO, str : String) : Nil
        ::Crystable::CBOR::Writer.new(io).write_text(str)
      end

      @[AlwaysInline]
      def self.write_head(io : IO, major : UInt8, value : UInt64) : Nil
        ::Crystable::CBOR::Writer.new(io).write_head(major, value)
      end

      # --- Streaming low-level CBOR helpers (for NodeCodec & SlotStore) ---

      def self.read_value_from(r : Pointer(SliceReader), depth : Int32 = MAX_DEPTH) : Value
        read_value(r, depth)
      rescue ex : ::Crystable::CBOR::DecodeError
        raise DecodeError.new(ex.message || "Malformed CBOR payload")
      end

      @[AlwaysInline]
      def self.read_text_from(r : Pointer(SliceReader)) : Bytes
        r.value.read_text_slice
      rescue ex : ::Crystable::CBOR::DecodeError
        raise DecodeError.new(ex.message || "Malformed CBOR payload")
      end

      @[AlwaysInline]
      def self.read_text_body_from(r : Pointer(SliceReader), initial : UInt8) : Bytes
        r.value.read_text_body(initial)
      rescue ex : ::Crystable::CBOR::DecodeError
        raise DecodeError.new(ex.message || "Malformed CBOR payload")
      end

      @[AlwaysInline]
      def self.read_length_from(r : Pointer(SliceReader), ai : UInt8, min_item_bytes : Int32 = 1) : Int32
        r.value.read_length(ai, min_item_bytes)
      rescue ex : ::Crystable::CBOR::DecodeError
        raise DecodeError.new(ex.message || "Malformed CBOR payload")
      end

      @[AlwaysInline]
      def self.read_int64_from(r : Pointer(SliceReader), ai : UInt8) : Int64
        r.value.read_int64_arg(ai)
      rescue ex : ::Crystable::CBOR::DecodeError
        raise DecodeError.new(ex.message || "Malformed CBOR payload")
      end

      @[AlwaysInline]
      def self.read_arg_from(r : Pointer(SliceReader), ai : UInt8) : UInt64
        r.value.read_arg(ai)
      rescue ex : ::Crystable::CBOR::DecodeError
        raise DecodeError.new(ex.message || "Malformed CBOR payload")
      end

      def self.read_tagged_from(r : Pointer(SliceReader), tag : UInt64, depth : Int32) : Value
        read_tagged(r, tag, depth)
      rescue ex : ::Crystable::CBOR::DecodeError
        raise DecodeError.new(ex.message || "Malformed CBOR payload")
      end

      def self.read_simple_from(r : Pointer(SliceReader), initial : UInt8) : Value
        read_simple(r, initial)
      rescue ex : ::Crystable::CBOR::DecodeError
        raise DecodeError.new(ex.message || "Malformed CBOR payload")
      end

      def self.reject_trailing_from!(reader : SliceReader) : Nil
        reject_trailing!(reader)
      end

      def self.skip_item_slice(r : Pointer(SliceReader), depth : Int32 = MAX_DEPTH) : Bytes
        r.value.skip_item(
          depth: depth,
          allow_indefinite: false,
          validate_utf8: true,
          strict_map_text_keys: true,
          strict_tags: true,
        )
      rescue ex : ::Crystable::CBOR::DecodeError
        raise DecodeError.new(ex.message || "Malformed CBOR payload")
      end

      # --- Decoder (backed by Crystable::CBOR::Reader) ---

      private def self.reject_trailing!(reader : SliceReader) : Nil
        reader.reject_trailing!
      rescue ex : ::Crystable::CBOR::DecodeError
        raise DecodeError.new(ex.message || "Trailing bytes after CBOR payload")
      end

      private def self.read_optional_path(r : Pointer(SliceReader)) : {RawRequest::PathKind, Bytes?}
        initial = r.value.read_byte
        return {RawRequest::PathKind::None, nil} if initial == SIMPLE_NULL || initial == SIMPLE_UNDEFINED
        case initial >> 5
        when MAJOR_TEXT
          {RawRequest::PathKind::Text, r.value.read_text_body(initial)}
        when MAJOR_BYTES
          {RawRequest::PathKind::Binary, r.value.read_bytes_body(initial)}
        else
          raise DecodeError.new("Request path must be text, binary path plan, or null")
        end
      end

      # Zero-copy fast path for scalar text/bytes AND structured map/array/set SET values.
      private def self.read_set_value(r : Pointer(SliceReader), max_depth : Int32) : {Bytes?, Bool, Value, Bytes?}
        start = r.value.pos
        initial = r.value.read_byte
        case initial >> 5
        when MAJOR_TEXT
          {r.value.read_text_body(initial), true, nil, nil}
        when MAJOR_BYTES
          {r.value.read_bytes_body(initial), false, nil, nil}
        when MAJOR_MAP, MAJOR_ARRAY, MAJOR_TAG
          r.value.skip_after_initial(
            initial,
            depth: max_depth,
            allow_indefinite: false,
            validate_utf8: true,
            strict_map_text_keys: true,
            strict_tags: true,
          )
          {nil, false, nil, r.value.slice_range(start, r.value.pos)}
        else
          {nil, false, read_value_after_initial(r, initial, max_depth), nil}
        end
      end

      private def self.read_value(r : Pointer(SliceReader), depth : Int32) : Value
        read_value_after_initial(r, r.value.read_byte, depth)
      end

      private def self.read_value_after_initial(r : Pointer(SliceReader), initial : UInt8, depth : Int32) : Value
        ai = initial & 0x1f_u8

        case initial >> 5
        when MAJOR_UINT
          r.value.read_int64_arg(ai)
        when MAJOR_NEGINT
          -1_i64 - r.value.read_int64_arg(ai)
        when MAJOR_BYTES
          r.value.read_bytes_body(initial).dup
        when MAJOR_TEXT
          String.new(r.value.read_text_body(initial))
        when MAJOR_ARRAY
          raise DecodeError.new("CBOR payload is nested too deeply") if depth <= 0
          len = r.value.read_length(ai)
          r.value.reserve(len)
          arr = Array(Value).new(Math.min(len, MAX_INITIAL_CAPACITY))
          len.times do
            r.value.unreserve(1)
            arr << read_value(r, depth - 1)
          end
          arr
        when MAJOR_MAP
          raise DecodeError.new("CBOR payload is nested too deeply") if depth <= 0
          len = r.value.read_length(ai, min_item_bytes: 2)
          r.value.reserve(len * 2)
          map = Hash(String, Value).new(initial_capacity: Math.min(len, MAX_INITIAL_CAPACITY))
          len.times do
            r.value.unreserve(1)
            key = KeyIntern.intern_bytes(r.value.read_text_slice)
            r.value.unreserve(1)
            map[key] = read_value(r, depth - 1)
          end
          raise DecodeError.new("CBOR map has duplicate keys") unless map.size == len
          map
        when MAJOR_TAG
          read_tagged(r, r.value.read_arg(ai), depth)
        else
          read_simple(r, initial)
        end
      end

      private def self.read_tagged(r : Pointer(SliceReader), tag : UInt64, depth : Int32) : Value
        case tag
        when TAG_DATETIME
          str = String.new(r.value.read_text_slice)
          begin
            Time::Format::RFC_3339.parse(str)
          rescue Time::Format::Error | ArgumentError
            raise DecodeError.new("Invalid RFC 3339 datetime: #{str.inspect}")
          end
        when TAG_EPOCH
          read_epoch(r, depth)
        when TAG_SET
          raise DecodeError.new("CBOR payload is nested too deeply") if depth <= 0
          arr = read_value(r, depth - 1).as?(Array(Value)) || raise DecodeError.new("CBOR set tag requires an array")
          set = Set(Value).new(initial_capacity: Math.min(arr.size, MAX_INITIAL_CAPACITY))
          arr.each { |item| set << item }
          set
        else
          raise DecodeError.new("Unsupported CBOR tag: #{tag}")
        end
      end

      private def self.read_epoch(r : Pointer(SliceReader), depth : Int32) : Time
        raise DecodeError.new("CBOR payload is nested too deeply") if depth <= 0
        case seconds = read_value(r, depth - 1)
        when Int64
          Time.unix(seconds)
        when Float64
          Time.unix_ns((seconds * 1_000_000).round.to_i128 * 1000)
        else
          raise DecodeError.new("CBOR epoch tag requires a number")
        end
      rescue ArgumentError | OverflowError
        raise DecodeError.new("CBOR epoch time is out of range")
      end

      private def self.read_simple(r : Pointer(SliceReader), initial : UInt8) : Value
        case initial
        when SIMPLE_FALSE                  then false
        when SIMPLE_TRUE                   then true
        when SIMPLE_NULL, SIMPLE_UNDEFINED then nil
        when SIMPLE_F16                    then r.value.read_f16_be
        when SIMPLE_F32                    then r.value.read_f32_be.to_f64
        when SIMPLE_F64                    then r.value.read_f64_be
        else
          raise DecodeError.new("Unsupported CBOR simple value: 0x#{initial.to_s(16)}")
        end
      end
    end
  end
end
