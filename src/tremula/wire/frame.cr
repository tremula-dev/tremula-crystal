require "../errors"

module Tremula
  # The wire protocol. `guides/PROTOCOL.md` is the normative description.
  module Wire
    PROTOCOL_VERSION = 1_u8
    HEADER_SIZE      =    8
    MAX_FRAME_BYTES  = 64 * 1024 * 1024 # 64 MiB

    # Payload cap for connections that have not authenticated on an ACL-enabled server.
    MAX_UNAUTHENTICATED_FRAME_BYTES = 64 * 1024

    # Id for NO_REPLY requests, and for Error frames that end the connection.
    CONNECTION_ID = 0_u16

    # Raised when the byte stream itself is invalid. The frame boundary can no
    # longer be trusted, so the connection has to be closed.
    class ProtocolError < Error
    end

    enum FrameType : UInt8
      Request  = 1
      Response = 2
      Error    = 3
      Push     = 4

      def allowed_flags : FrameFlags
        case self
        in .request?           then FrameFlags::NoReply | FrameFlags::Forwarded
        in .push?              then FrameFlags::EndOfStream
        in .response?, .error? then FrameFlags::None
        end
      end
    end

    # 0x02 is reserved for payload compression.
    @[Flags]
    enum FrameFlags : UInt8
      NoReply     = 0x01
      Forwarded   = 0x04
      EndOfStream = 0x08
    end

    # Fixed 8-byte big-endian header, one machine word:
    #   byte 0:     protocol version (high nibble) | frame type (low nibble)
    #   byte 1:     flags
    #   bytes 2..3: id (UInt16)
    #   bytes 4..7: payload length (UInt32)
    struct Header
      getter type : FrameType
      getter flags : FrameFlags
      getter id : UInt16
      getter payload_len : UInt32

      def initialize(@type, @id, @payload_len, @flags = FrameFlags::None)
      end

      def encode(buf : Bytes) : Nil
        buf[0] = (PROTOCOL_VERSION << 4) | @type.value
        buf[1] = @flags.value
        IO::ByteFormat::BigEndian.encode(@id, buf[2, 2])
        IO::ByteFormat::BigEndian.encode(@payload_len, buf[4, 4])
      end

      def self.decode(buf : Bytes, max_payload : Int32 = MAX_FRAME_BYTES) : Header
        version = buf[0] >> 4
        unless version == PROTOCOL_VERSION
          raise ProtocolError.new("Unsupported wire protocol version: #{version}")
        end

        type = FrameType.from_value?(buf[0] & 0x0f_u8) || raise ProtocolError.new("Unknown frame type: #{buf[0] & 0x0f_u8}")
        unless buf[1] & ~type.allowed_flags.value == 0
          raise ProtocolError.new("Invalid flags 0x#{buf[1].to_s(16)} on #{type} frame")
        end

        payload_len = IO::ByteFormat::BigEndian.decode(UInt32, buf[4, 4])
        if payload_len > max_payload
          raise ProtocolError.new("Frame payload of #{payload_len} bytes exceeds limit of #{max_payload}")
        end

        new(type, IO::ByteFormat::BigEndian.decode(UInt16, buf[2, 2]), payload_len, FrameFlags.new(buf[1]))
      end
    end

    struct Frame
      getter type : FrameType
      getter id : UInt16
      getter payload : Bytes
      getter flags : FrameFlags

      def initialize(@type : FrameType, @id : UInt16, @payload : Bytes, @flags : FrameFlags = FrameFlags::None)
      end

      def write(io : IO) : Nil
        header = uninitialized UInt8[HEADER_SIZE]
        Header.new(@type, @id, @payload.bytesize.to_u32, @flags).encode(header.to_slice)
        io.write(header.to_slice)
        io.write(@payload) unless @payload.empty?
      end

      # Resets `buf`, yields it for the payload, then fills in the header, leaving
      # one contiguous frame that can be sent with a single write.
      def self.build(buf : IO::Memory, type : FrameType, id : UInt16, flags : FrameFlags = FrameFlags::None, & : IO::Memory ->) : Bytes
        buf.clear
        append(buf, type, id, flags) { |io| yield io }
        buf.to_slice[0, buf.pos]
      end

      # Appends a complete frame onto `buf` without clearing existing buffered frames,
      # allowing multiple pipelined replies to coalesce into a single socket write.
      def self.append(buf : IO::Memory, type : FrameType, id : UInt16, flags : FrameFlags = FrameFlags::None, & : IO::Memory ->) : Int32
        start_pos = buf.pos
        placeholder = StaticArray(UInt8, HEADER_SIZE).new(0_u8)
        buf.write(placeholder.to_slice)
        yield buf
        end_pos = buf.pos
        payload_len = end_pos - start_pos - HEADER_SIZE
        if payload_len > MAX_FRAME_BYTES
          buf.pos = start_pos
          raise ClientError.new("TOOBIG", "Encoded payload of #{payload_len} bytes exceeds the #{MAX_FRAME_BYTES}-byte frame limit")
        end
        Header.new(type, id, payload_len.to_u32, flags).encode(buf.to_slice[start_pos, HEADER_SIZE])
        end_pos - start_pos
      end

      def self.read(io : IO) : Frame
        buf = uninitialized UInt8[HEADER_SIZE]
        io.read_fully(buf.to_slice)
        header = Header.decode(buf.to_slice)
        payload = Bytes.new(header.payload_len)
        io.read_fully(payload) unless payload.empty?
        new(header.type, header.id, payload, header.flags)
      end
    end

    # Raised for a request that is larger than the server allows. The connection can go on.
    class TooLargeError < ClientError
      getter header : Header

      def initialize(@header : Header, limit : Int32)
        super("TOOBIG", "The request has #{@header.payload_len} bytes, but this server only takes up to #{limit}")
      end
    end

    # High-throughput buffered frame reader that coalesces socket reads into
    # 16 KiB chunks, exposes non-blocking `has_buffered?` for pipeline write
    # coalescing, and avoids per-frame payload allocations when `copy_payload: false`.
    class BufferedFrameReader
      BUFFER_SIZE = 16 * 1024

      # The block tells whether to go on when nothing has arrived for as long as the read
      # timeout.
      def initialize(@io : IO, &@patient : -> Bool)
        @buf = Bytes.new(BUFFER_SIZE)
        @pos = 0
        @limit = 0
      end

      def self.new(io : IO)
        new(io) { false }
      end

      def has_buffered? : Bool
        @pos < @limit
      end

      # Called before each socket read when a deadline is active so read timeouts stay bounded.
      property on_deadline : (Time::Span -> Nil)?

      # A frame of more than `max_payload` ends the connection, and with more than `limit`, it is skipped
      # and raises `TooLargeError`.
      def read_frame(copy_payload : Bool = true, max_payload : Int32 = MAX_FRAME_BYTES, limit : Int32 = max_payload, deadline : Time::Instant? = nil) : Frame
        header_buf = uninitialized UInt8[HEADER_SIZE]
        read_exact(header_buf.to_slice, deadline)
        header = Header.decode(header_buf.to_slice, max_payload)
        payload_len = header.payload_len
        if payload_len > limit
          skip(payload_len.to_i64, deadline)
          raise TooLargeError.new(header, limit)
        end

        payload : Bytes = if payload_len == 0
          Bytes.empty
        elsif !copy_payload && payload_len <= BUFFER_SIZE
          if (@limit - @pos) < payload_len
            # Compact unread bytes to front of buffer so small straddling frames stay zero-alloc
            avail = @limit - @pos
            if avail > 0 && @pos > 0
              @buf.to_unsafe.move_from(@buf.to_unsafe + @pos, avail)
            end
            @pos = 0
            @limit = avail
            while @limit < payload_len
              n = receive(@buf[@limit, BUFFER_SIZE - @limit], deadline)
              @limit += n
            end
          end
          slice = @buf[@pos, payload_len]
          @pos += payload_len
          slice
        else
          out_buf = Bytes.new(payload_len)
          read_exact(out_buf, deadline)
          out_buf
        end

        Frame.new(header.type, header.id, payload, header.flags)
      end

      private def skip(bytes : Int64, deadline : Time::Instant? = nil) : Nil
        waste = Bytes.new(Math.min(bytes, BUFFER_SIZE.to_i64))
        while bytes > 0
          part = waste[0, Math.min(bytes, waste.size.to_i64)]
          read_exact(part, deadline)
          bytes -= part.size
        end
      end

      private def receive(into : Bytes, deadline : Time::Instant? = nil) : Int32
        loop do
          if dl = deadline
            left = dl - Time.instant
            raise IO::TimeoutError.new("Authentication timed out") if left <= Time::Span.zero
            @on_deadline.try(&.call(left))
          end
          n = @io.read(into)
          raise IO::EOFError.new("Connection closed") if n == 0
          return n
        rescue ex : IO::TimeoutError
          raise ex if deadline || !@patient.call
        end
      end

      private def read_exact(dest : Bytes, deadline : Time::Instant? = nil) : Nil
        offset = 0
        remaining = dest.bytesize

        while remaining > 0
          avail = @limit - @pos
          if avail > 0
            take = avail < remaining ? avail : remaining
            @buf[@pos, take].copy_to(dest[offset, take])
            @pos += take
            offset += take
            remaining -= take
          else
            # If remaining is large, read straight into dest to avoid extra copy
            if remaining >= BUFFER_SIZE
              n = receive(dest[offset, remaining], deadline)
              offset += n
              remaining -= n
              next
            end
            n = receive(@buf, deadline)
            @pos = 0
            @limit = n
          end
        end
      end
    end
  end
end
