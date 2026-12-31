module Tremula
  alias Value = String |
                Bytes |
                Int64 |
                Float64 |
                Bool |
                Time |
                Array(Value) |
                Hash(String, Value) |
                Set(Value)?

  module ValueHelpers
    # Recursively converts plain Crystal literals (`Hash`, `Array`, `Set`, `Int32`,
    # `Float32`, etc.) into a `Tremula::Value` so callers can pass natural literals
    # without manual `.as(Tremula::Value)` casts.
    def self.coerce(value) : Value
      result : Value = case value
      when Value
        value
      when Int
        value.to_i64
      when Float
        value.to_f64
      when Hash
        map = Hash(String, Value).new(initial_capacity: value.size)
        value.each { |k, v| map[k.to_s] = coerce(v) }
        map
      when Array
        arr = Array(Value).new(value.size)
        value.each { |item| arr << coerce(item) }
        arr
      when Set
        set = Set(Value).new(initial_capacity: value.size)
        value.each { |item| set << coerce(item) }
        set
      else
        coerce_fallback(value)
      end
      result
    end

    # A copy that shares nothing with `value` that can be changed.
    def self.copy(value : Value) : Value
      case value
      when Array(Value)
        list = Array(Value).new(value.size)
        value.each { |item| list << copy(item) }
        list
      when Hash(String, Value)
        map = Hash(String, Value).new(initial_capacity: value.size)
        value.each { |key, item| map[key] = copy(item) }
        map
      when Set(Value)
        set = Set(Value).new(initial_capacity: value.size)
        value.each { |item| set << copy(item) }
        set
      when Bytes
        value.dup
      else
        value
      end
    end

    private def self.coerce_fallback(value) : Value
      raise ArgumentError.new("Unsupported Tremula value type: #{value.class}")
    end

    def self.as_int64(value : Value) : Int64?
      case value
      when Int64
        value
      when String
        value.to_i64?
      end
    end

    def self.as_float64(value : Value) : Float64?
      case value
      when Float64
        value
      when Int64
        value.to_f64
      when String
        value.to_f64?
      end
    end

    def self.as_bool(value : Value) : Bool?
      value if value.is_a?(Bool)
    end

    def self.as_string(value : Value) : String?
      value if value.is_a?(String)
    end

    # About how much memory a value takes, including its place in a collection.
    def self.estimate_bytes(value : Value) : Int64
      case value
      when String
        56_i64 + value.bytesize.to_i64
      when Bytes
        64_i64 + value.bytesize.to_i64
      when Array(Value)
        total = 80_i64
        value.each { |item| total += estimate_bytes(item) }
        total
      when Hash(String, Value)
        total = 128_i64
        value.each { |k, v| total += 64_i64 + k.bytesize.to_i64 + estimate_bytes(v) }
        total
      when Set(Value)
        total = 128_i64
        value.each { |item| total += 32_i64 + estimate_bytes(item) }
        total
      else
        32_i64
      end
    end
  end
end
