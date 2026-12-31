require "sync"
require "openssl"
require "../client"
require "./node_info"

module Tremula
  module Cluster
    # Connections to other nodes, one for each, that all requests to a node share.
    class PeerPool
      CONNECT_TIMEOUT = 2.seconds

      # Raised if nothing accepts connections at the address of a node.
      class RefusedError < IO::Error
      end

      private class Peer
        property client : Client?
        getter fast_client = Atomic(Client?).new(nil)
        # The connection that is being made, if any.
        property attempt : Attempt?
        # Connections that subscriptions use.
        getter followers = Array(Client).new
        getter mutex = Sync::Mutex.new
      end

      private class Attempt
        # Closed when there is a result, or nobody should wait for it any more.
        getter done = Channel(Nil).new
        property result : Client | Exception = IO::Error.new("The connection was given up")
      end

      @peers = Atomic(Hash(String, Peer)).new(Hash(String, Peer).new)
      @mutex = Sync::Mutex.new
      @closed = Atomic(Bool).new(false)

      # `secret` is what nodes of a cluster authenticate with. Other clients don't need it.
      def initialize(@secret : String? = nil, @tls : Bool | OpenSSL::SSL::Context::Client = false)
      end

      # Changes what new connections use.
      def access(secret : String, tls : Bool | OpenSSL::SSL::Context::Client) : Nil
        @mutex.synchronize { @secret, @tls = secret, tls }
      end

      # An open connection to the node. Lock-free on the common already-connected path.
      def get(node : NodeInfo) : Client
        peer = @peers.get(:acquire)[node.id]?
        if peer
          if client = peer.fast_client.get(:acquire)
            return client unless client.closed?
          end
        else
          peer = peer_for(node.id)
        end
        attempt = peer.mutex.synchronize do
          client = peer.client
          return client if client && !client.closed?
          raise closed_error if @closed.get(:acquire)
          peer.attempt ||= start_attempt(peer, node)
        end
        attempt.done.receive?
        result = attempt.result
        # Many fibers can get the same error.
        raise IO::Error.new(result.message, cause: result) if result.is_a?(Exception)
        result
      end

      # Connects in the background, so that nobody has to wait for a node once it is given up.
      private def start_attempt(peer : Peer, node : NodeInfo) : Attempt
        attempt = Attempt.new
        spawn do
          result = begin
            connect(node)
          rescue ex
            ex
          end
          wanted = peer.mutex.synchronize do
            next false unless peer.attempt.same?(attempt)
            peer.attempt = nil
            if result.is_a?(Client)
              peer.client = result
              peer.fast_client.set(result, :release)
            end
            attempt.result = result
            attempt.done.close
            true
          end
          result.close if !wanted && result.is_a?(Client)
        end
        attempt
      end

      # Opens a connection for a subscription. It is closed when the node is given up, so that
      # nobody waits for events that can't arrive.
      def follow(node : NodeInfo) : Client
        client = connect(node)
        begin
          peer = peer_for(node.id)
          peer.mutex.synchronize do
            raise closed_error if @closed.get(:acquire)
            peer.followers.reject!(&.closed?)
            peer.followers << client
          end
        rescue ex
          client.close
          raise ex
        end
        client
      end

      # Ends all requests to a node with an error, so that they can go to another one.
      def drop(id : String) : Nil
        peer = @peers.get(:acquire)[id]? || return
        clients = peer.mutex.synchronize do
          peer.attempt.try(&.done.close)
          peer.attempt = nil
          ended = peer.followers.dup
          peer.followers.clear
          peer.client.try { |client| ended << client }
          peer.client = nil
          peer.fast_client.set(nil, :release)
          ended
        end
        clients.each(&.close)
      end

      private def peer_for(id : String) : Peer
        if existing = @peers.get(:acquire)[id]?
          return existing
        end
        @mutex.synchronize do
          raise closed_error if @closed.get(:acquire)
          cur = @peers.get(:relaxed)
          if existing = cur[id]?
            existing
          else
            created = Peer.new
            next_map = cur.dup
            next_map[id] = created
            @peers.set(next_map, :release)
            created
          end
        end
      end

      private def closed_error : IO::Error
        Client::NotSentError.new("Client is closed")
      end

      # Opens a connection that the caller must close.
      def connect(node : NodeInfo, timeout : Time::Span = CONNECT_TIMEOUT) : Client
        raise closed_error if @closed.get(:acquire)
        secret, tls = @mutex.synchronize { {@secret, @tls} }
        client = Client.new(node.host, node.port, tls: tls, connect_timeout: timeout, tls_name: node.tls_name)
        begin
          client.call(Wire::Request.new("auth", value: secret), timeout: timeout) if secret
        rescue ex
          client.close
          raise ex.is_a?(ClientError) ? IO::Error.new("Node #{node.id} rejects this one: #{ex.message}") : ex
        end
        client
      rescue ex : Socket::Error | OpenSSL::Error
        if ex.is_a?(Socket::Error) && ex.os_error == Errno::ECONNREFUSED
          raise RefusedError.new("Node #{node.id} is not running: #{ex.message}")
        end
        raise IO::Error.new("Can't connect to node #{node.id}: #{ex.message}")
      end

      # Closes the connections to nodes that aren't among `ids`.
      def keep_only(ids : Enumerable(String)) : Nil
        gone = @peers.get(:acquire).keys.reject { |id| ids.includes?(id) }
        return if gone.empty?
        gone.each { |id| drop(id) }
        @mutex.synchronize do
          cur = @peers.get(:relaxed)
          next_map = cur.dup
          gone.each { |id| next_map.delete(id) }
          @peers.set(next_map, :release)
        end
      end

      # Closes all connections. Nothing opens one again.
      def close_all : Nil
        # Nobody can add a node once this is so, so none is missed.
        @mutex.synchronize { @closed.set(true, :release) }
        keep_only(Array(String).new)
      end
    end
  end
end
