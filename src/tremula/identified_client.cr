require "./operations"
require "./connection_operations"

module Tremula
  # Somebody who uses the application, so that a client can do something on their behalf.
  private struct Identity
    @value : Value

    # Raises without an identity, which would make this the application itself. Changing `value` later has no effect.
    def initialize(value : Value)
      raise ArgumentError.new("An identity can't be nil. Without one, a request is from the application itself") if value.nil?
      @value = ValueHelpers.copy(value)
    end

    def on(request : Wire::Request) : Wire::Request
      request.with_identity(@value, replace: true)
    end

    def on(requests : Array(Wire::Request)) : Array(Wire::Request)
      requests.map { |request| on(request) }
    end
  end

  # What `Client#with_identity` returns: the same connection, but all requests have the identity. It isn't a
  # `Client`, so that nothing can be used by mistake that wouldn't add that. If a single request has the option
  # `identity`, too, that of the view counts.
  class IdentifiedClient
    include Operations
    include ConnectionOperations

    @identity : Identity

    # :nodoc:
    def initialize(@client : Client, identity : Value)
      @identity = Identity.new(identity)
    end

    def call(request : Wire::Request, forwarded : Bool = false, timeout : Time::Span? = nil) : Value
      @client.call(@identity.on(request), forwarded, timeout)
    end

    # See `Client#send_no_reply`.
    def send_no_reply(op : String, path : String? = nil, value : Value = nil, opts : Hash(String, Value)? = nil) : Nil
      @client.send_no_reply(op, path, value, @identity.on(Wire::Request.new(op, path, value, opts)).opts)
    end

    # See `Client#pipeline`.
    def pipeline(requests : Array(Wire::Request)) : Array(Value)
      @client.pipeline(@identity.on(requests))
    end

    # :nodoc:
    def subscribe(request : Wire::Request, buffer_size : Int32 = 64, forwarded : Bool = false) : ClientSubscription
      @client.subscribe(@identity.on(request), buffer_size, forwarded)
    end

    # See `Client#unsubscribe`.
    def unsubscribe(sub : ClientSubscription) : Bool
      @client.unsubscribe(sub)
    end
  end

  # What `ClusterClient#with_identity` returns.
  class IdentifiedClusterClient
    include Operations

    @identity : Identity

    # :nodoc:
    def initialize(@client : ClusterClient, identity : Value)
      @identity = Identity.new(identity)
    end

    def call(op : String, path : String? = nil, value : Value = nil, opts : Hash(String, Value)? = nil) : Value
      call(Wire::Request.new(op, path, value, opts))
    end

    def call(request : Wire::Request) : Value
      @client.call(@identity.on(request))
    end

    # See `ClusterClient#pipeline`.
    def pipeline(requests : Array(Wire::Request)) : Array(Value)
      @client.pipeline(@identity.on(requests))
    end
  end
end
