require "random/secure"
require "../types"
require "../version"

module Tremula
  module Cluster
    # One run of a node. The id has a random suffix, so that a node that restarts, and
    # has lost what it had in memory, is a different one.
    #
    # A `suspended` node didn't respond. Others have taken over from it, and it has no say
    # in changes to the manifest until it is back. `since` is the epoch that did that.
    #
    # With a `journal`, it still has its latest writes after a crash.
    #
    # `version` is that of its program, and `formats` are the storage/wire format range it supports.
    #
    # `tls_name` is what its certificate is for, if that isn't its host.
    record NodeInfo, id : String, name : String, host : String, port : Int32, leaving : Bool = false, suspended : Bool = false, since : Int64 = 0_i64, journal : Bool = false, version : String = VERSION, formats : Range(Int32, Int32) = 1..1, tls_name : String? = nil do
      def self.new_id(name : String) : String
        "#{name}~#{Random::Secure.hex(4)}"
      end

      def to_value : Value
        Hash(String, Value){"name" => @name, "host" => @host, "port" => @port.to_i64, "leaving" => @leaving, "suspended" => @suspended, "since" => @since, "journal" => @journal, "version" => @version, "formats" => [@formats.begin.to_i64, @formats.end.to_i64] of Value, "tls_name" => @tls_name}
      end

      def self.from_value(id : String, value : Value) : NodeInfo
        map = value.as(Hash(String, Value))
        oldest, newest = map["formats"].as(Array(Value)).map(&.as(Int64).to_i32)
        new(
          id, map["name"].as(String), map["host"].as(String), map["port"].as(Int64).to_i32, map["leaving"].as(Bool), map["suspended"].as(Bool),
          map["since"].as(Int64), map["journal"].as(Bool), map["version"].as(String), oldest..newest, map["tls_name"].as(String?)
        )
      end
    end
  end
end
