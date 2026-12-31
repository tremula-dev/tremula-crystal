require "crystable"
require "./types"
require "./errors"
require "./wire/codec"

module Tremula
  # Converts between `Crystable::Codable` structs/classes and `Tremula::Value`
  # trees using RFC 8949 CBOR as the shared intermediate representation.
  #
  # Supports `@[Crystable::Field(name: "...", include_nil: ...)]`, nested structs/classes,
  # optional fields, arrays, hashes, sets, enums, `UUID`, and `Time`.
  module ObjectMapper
    # Encodes a `Crystable::Encodable` object into a `Tremula::Value` tree.
    def self.to_value(object : Crystable::Encodable) : Value
      Wire::Codec.decode_value(object.encode_cbor_bytes)
    end

    # Decodes a `Tremula::Value` tree into a `Crystable::Decodable` type `T`.
    def self.from_value(value : Value, type : T.class) : T forall T
      io = IO::Memory.new(128)
      encode_cbor_for_crystable(io, value)
      type.decode_cbor(io.to_slice)
    end

    # Encodes a `Tremula::Value` as CBOR compatible with `Crystable::CBOR::DirectDecoder`.
    # Writes native Tremula `Time` values as RFC 3339 text and `Set(Value)` as CBOR arrays
    # so both Crystable-originated and native Tremula values decode seamlessly.
    private def self.encode_cbor_for_crystable(io : IO, value : Value) : Nil
      w = ::Crystable::CBOR::Writer.new(io)
      case value
      when Nil     then w.write_nil
      when Bool    then w.write_bool(value)
      when Int64   then w.write_int(value)
      when Float64 then w.write_float64(value)
      when String  then w.write_text(value)
      when Bytes   then w.write_bytes(value)
      when Time
        text = value.nanosecond == 0 ? value.to_rfc3339 : value.to_rfc3339(fraction_digits: 9)
        w.write_text(text)
      when Array(Value)
        w.write_array_header(value.size)
        value.each { |item| encode_cbor_for_crystable(io, item) }
      when Hash(String, Value)
        w.write_map_header(value.size)
        value.each do |k, v|
          w.write_text(k)
          encode_cbor_for_crystable(io, v)
        end
      when Set(Value)
        w.write_array_header(value.size)
        value.each { |item| encode_cbor_for_crystable(io, item) }
      end
    end
  end

  module ValueHelpers
    private def self.coerce_fallback(value) : Value
      if value.is_a?(Crystable::Encodable)
        ObjectMapper.to_value(value)
      else
        raise ArgumentError.new("Unsupported Tremula value type: #{value.class}")
      end
    end
  end
end
