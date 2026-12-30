require "pathological"
require "./errors"

module Tremula
  # Path syntax shared by the engine, router, indexes, and clients.
  # Delegates parsing, key classification, and canonical joining directly to `pathological`
  # while enforcing Tremula's tree depth limit and translating parse errors to `Tremula::InvalidPathError`.
  module Paths
    # Bounds tree depth, and therefore recursion when encoding or releasing a tree.
    MAX_SEGMENTS = 128

    @[AlwaysInline]
    def self.key_byte?(byte : UInt8) : Bool
      Pathological.key_byte?(byte)
    end

    def self.parse(path : String) : Array(Pathological::PathSegment)
      Pathological::PathParser.parse(path, max_segments: MAX_SEGMENTS)
    rescue ex : Pathological::InvalidPathError
      raise InvalidPathError.new(ex.message || "Invalid path: #{path.inspect}")
    end

    # The inverse of `parse` for paths of keys and indexes.
    def self.join(segments : Array(Pathological::PathSegment)) : String
      Pathological.join(segments)
    end
  end
end
