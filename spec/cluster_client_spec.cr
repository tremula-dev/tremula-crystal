require "socket"
require "./spec_helper"

private alias Request = Tremula::Wire::Request

# Something that speaks the protocol, and answers what the block says: a value, an error, or nothing at all.
private class FakeNode
  enum Silence
    # Closes the connection instead of answering.
    HangUp
    # Goes on without an answer.
    Ignore
  end

  alias Answer = Tremula::Value | Tremula::ClientError | Silence

  getter port : Int32
  getter seen = Array(Request).new
  getter connections = 0
  # Called with each request and its id.
  property answer : Request, UInt16 -> Answer = ->(_request : Request, _id : UInt16) { true.as(Answer) }
  property topology : Tremula::Value = nil
  @mutex = Mutex.new

  def initialize
    @server = TCPServer.new("127.0.0.1", 0)
    @port = @server.local_address.port
    spawn do
      while socket = @server.accept?
        @connections += 1
        serve(socket)
      end
    end
  end

  def close : Nil
    @server.close
  end

  # What it was asked, but for the topology.
  def ops : Array(String)
    @mutex.synchronize { @seen.map(&.op) }
  end

  private def serve(socket : TCPSocket) : Nil
    spawn do
      reader = Tremula::Wire::BufferedFrameReader.new(socket)
      while frame = reader.read_frame
        request = Tremula::Wire::Codec.decode_request(frame.payload)
        if request.op == "cluster.topology"
          reply(socket, frame.id, @topology)
          next
        end
        @mutex.synchronize { @seen << request }
        case answer = @answer.call(request, frame.id)
        in Silence
          break if answer.hang_up?
        in Tremula::ClientError then reply(socket, frame.id, answer)
        in Tremula::Value       then reply(socket, frame.id, answer)
        end
      end
    rescue IO::Error
    ensure
      socket.close
    end
  end

  def reply(socket : IO, id : UInt16, answer : Tremula::Value | Tremula::ClientError) : Nil
    type = answer.is_a?(Tremula::ClientError) ? Tremula::Wire::FrameType::Error : Tremula::Wire::FrameType::Response
    socket.write(Tremula::Wire::Frame.build(IO::Memory.new, type, id) do |io|
      answer.is_a?(Tremula::ClientError) ? Tremula::Wire::Codec.encode_error(answer, io) : Tremula::Wire::Codec.encode_value(answer, io)
    end)
    socket.flush
  end
end

private def value_of(value) : Tremula::Value
  Tremula::ValueHelpers.coerce(value)
end

private TRY_AGAIN = Tremula::ClientError.new("TRYAGAIN", "Not now")

# A client of a cluster of fake nodes. The slots are spread over all of them.
private def with_cluster(size : Int32, write_timeout : Time::Span? = nil, &)
  nodes = Array.new(size) { FakeNode.new }
  infos = nodes.map_with_index { |node, i| {"n#{i}", Tremula::Cluster::NodeInfo.new("n#{i}", "n#{i}", "127.0.0.1", node.port).to_value} }.to_h
  slots = Array.new(16) { |i| {"primary" => "n#{i % size}", "in_sync" => ["n#{i % size}"]} }
  topology = value_of({"epoch" => 1, "slot_count" => 16, "default_depth" => 1, "rules" => {} of String => Int32, "nodes" => infos, "slots" => slots})
  nodes.each(&.topology = topology)
  client = Tremula::ClusterClient.new([{"127.0.0.1", nodes[0].port}], write_timeout: write_timeout)
  begin
    yield client, nodes
  ensure
    client.close
    nodes.each(&.close)
  end
end

private def attach(former = false) : Request
  opts = Hash(String, Tremula::Value){"pattern" => "users.*", "name" => "names"}
  former ? (opts["former"] = true) : (opts["component"] = "ab")
  Request.new("plugin.attach", opts: opts)
end

private def set(path : String = "a") : Request
  Request.new("set", path, 1_i64)
end

private def error_of(& : ->) : Exception?
  yield
  nil
rescue ex
  ex
end

private def code(& : ->) : String?
  error_of { yield }.as(Tremula::ClientError?).try(&.code)
end

private def answer_with(node : FakeNode, &block : Request, Int32 -> FakeNode::Answer) : Nil
  counts = Hash(String, Int32).new(0)
  mutex = Mutex.new
  node.seen.clear
  node.answer = ->(request : Request, _id : UInt16) do
    name = request.opts.try(&.has_key?("former")) ? "roll_back" : request.op
    block.call(request, mutex.synchronize { counts[name] += 1 })
  end
end

private def former?(request : Request) : Bool
  !!request.opts.try(&.has_key?("former"))
end

describe Tremula::ClusterClient do
  it "never goes back twice" do
    with_cluster(1) do |client, nodes|
      node = nodes[0]
      views = {
        -> { client.plugin_roll_back("users.*", "names").as(Tremula::Value) },
        -> { client.with_identity("ann").plugin_roll_back("users.*", "names").as(Tremula::Value) },
        -> { client.call(attach(former: true)) },
        -> { client.with_identity("ann").call(attach(former: true)) },
        -> { client.pipeline([attach(former: true)])[0] },
        -> { client.with_identity("ann").pipeline([attach(former: true)])[0] },
      }
      views.each do |go_back|
        answer_with(node) { TRY_AGAIN.as(FakeNode::Answer) }
        code { go_back.call }.should eq "TRYAGAIN"
        node.ops.should eq ["plugin.attach"]

        answer_with(node) { FakeNode::Silence::HangUp.as(FakeNode::Answer) }
        error = error_of { go_back.call }
        error.should be_a IO::Error
        error.should_not be_a Tremula::Client::NotSentError
        node.ops.should eq ["plugin.attach"]
        # Connecting again takes care of the rest.
        answer_with(node) { true.as(FakeNode::Answer) }
        client.get("a")
      end

      # Others may be repeated.
      answer_with(node) { |_, count| count == 1 ? TRY_AGAIN.as(FakeNode::Answer) : count == 2 ? FakeNode::Silence::HangUp : value_of({"changed" => true}) }
      client.plugin_attach("users.*", "names", "ab")["changed"].should be_true
      node.ops.should eq ["plugin.attach"] * 3
    end
  end

  it "goes back elsewhere if it is sure that nothing was sent" do
    failures = 0
    12.times do |i|
      with_cluster(2) do |client, nodes|
        nodes[1].close
        answer_with(nodes[0]) { value_of({"changed" => true}).as(FakeNode::Answer) }
        if i.even?
          client.plugin_roll_back("users.*", "names")["changed"].should be_true
        else
          client.pipeline([attach, attach(former: true)]).size.should eq 2
        end
        nodes[0].ops.should eq ["plugin.attach"] * (i.even? ? 1 : 2)
        failures += 1 if client.@has_failed.get
      end
    end
    # Otherwise, this has shown nothing.
    failures.should be > 0
  end

  it "judges each request of a pipeline by its own answer" do
    with_cluster(1) do |client, nodes|
      node = nodes[0]
      answer_with(node) do |request, count|
        if former?(request)
          value_of({"changed" => true}).as(FakeNode::Answer)
        else
          count == 1 ? TRY_AGAIN.as(FakeNode::Answer) : true.as(FakeNode::Answer)
        end
      end
      code { client.pipeline([attach, attach(former: true), set]) }.should eq "TRYAGAIN"
      node.ops.should eq ["plugin.attach", "plugin.attach", "set", "set"]

      # If only others fail, the result is as if they hadn't.
      answer_with(node) { |request, count| request.op == "set" && count < 3 ? TRY_AGAIN.as(FakeNode::Answer) : value_of("#{request.op} #{count}").as(FakeNode::Answer) }
      client.pipeline([attach, attach(former: true), set]).should eq ["plugin.attach 1", "plugin.attach 1", "set 3"]
      node.ops.should eq ["plugin.attach", "plugin.attach", "set", "set", "set"]

      # The first error counts, and the others are carried out all the same.
      answer_with(node) do |request, count|
        case request.path
        when "b" then Tremula::ClientError.new("WRONGTYPE", "b").as(FakeNode::Answer)
        when "c" then count <= 3 ? TRY_AGAIN.as(FakeNode::Answer) : true.as(FakeNode::Answer)
        else          true.as(FakeNode::Answer)
        end
      end
      code { client.pipeline([set("a"), set("b"), set("c")]) }.should eq "WRONGTYPE"
      node.seen.map(&.path).should eq ["a", "b", "c", "c"]
    end
  end

  it "ends a pipeline if it isn't known whether the plugins have changed" do
    {attach, attach(former: true), Request.new("plugin.detach", opts: attach.opts), Request.new("plugin.prune")}.each do |change|
      with_cluster(1) do |client, nodes|
        node = nodes[0]
        answer_with(node) { |request| request.op == "set" ? true.as(FakeNode::Answer) : FakeNode::Silence::HangUp.as(FakeNode::Answer) }
        error = error_of { client.pipeline([set, change, set]) }
        error.should be_a IO::Error
        error.should_not be_a Tremula::Client::NotSentError
        node.ops.should eq ["set", change.op]
      end
    end

    # What was answered before the connection ended is known.
    with_cluster(1) do |client, nodes|
      node = nodes[0]
      answer_with(node) { |request, count| request.op == "set" && count == 1 ? FakeNode::Silence::HangUp.as(FakeNode::Answer) : value_of("#{request.op} #{count}").as(FakeNode::Answer) }
      client.pipeline([attach(former: true), set]).should eq ["plugin.attach 1", "set 2"]
      node.ops.should eq ["plugin.attach", "set", "set"]
    end
  end

  it "sends everything about plugins to one node, in order" do
    with_cluster(3) do |client, nodes|
      20.times do
        nodes.each(&.seen.clear)
        requests = [Request.new("plugin.put", value: "x"), attach, set("a"), attach(former: true), set("b"), Request.new("plugin.list"), Request.new("plugin.prune"), set("c")]
        client.pipeline(requests)
        asked = nodes.map { |node| node.ops.select(&.starts_with?("plugin.")) }.reject(&.empty?)
        asked.should eq [["plugin.put", "plugin.attach", "plugin.attach", "plugin.list", "plugin.prune"]]
      end
    end
  end

  it "has the identity of a view, whatever a request says" do
    with_cluster(1) do |client, nodes|
      roles = ["reader"] of Tremula::Value
      view = client.with_identity(roles)
      roles << "admin"
      request = Request.new("get", "a", opts: Hash(String, Tremula::Value){"identity" => "bob"})
      view.call(request)
      view.call("get", "a", opts: request.opts)
      view.pipeline([request])
      nodes[0].seen.map(&.opts.not_nil!["identity"]).should eq [["reader"], ["reader"], ["reader"]]
    end
  end

  it "opens no connection after it was closed" do
    with_cluster(1) do |client, nodes|
      node = nodes[0]
      answer_with(node) { FakeNode::Silence::Ignore.as(FakeNode::Answer) }
      ended = Channel(Exception?).new(10)
      calls = [-> { client.get("a") }, -> { client.set("a", 1).as(Tremula::Value) }, -> { client.pipeline([set, set("b")]).as(Tremula::Value) }, -> { client.plugin_list.as(Tremula::Value) }]
      calls.each { |call| spawn { ended.send(error_of { call.call }) } }
      until node.seen.size == 5
        sleep 1.millisecond
      end
      client.close
      4.times { ended.receive.should be_a IO::Error }
      sleep 50.milliseconds
      before = node.connections
      calls.each { |call| error_of { call.call }.should be_a Tremula::Client::NotSentError }
      error_of { client.refresh! }.should be_a IO::Error
      sleep 50.milliseconds
      node.connections.should eq before
    end
  end

  it "ends requests that are waiting to try again when it is closed" do
    with_cluster(1) do |client, nodes|
      node = nodes[0]
      answer_with(node) { TRY_AGAIN.as(FakeNode::Answer) }
      ended = Channel(Exception?).new(3)
      {-> { client.set("a", 1).as(Tremula::Value) }, -> { client.pipeline([set]).as(Tremula::Value) }, -> { client.get("a") }}.each { |call| spawn { ended.send(error_of { call.call }) } }
      sleep 30.milliseconds
      client.close
      3.times do
        select
        when error = ended.receive
          error.should_not be_nil
          # Something was sent before.
          error.should_not be_a Tremula::Client::NotSentError
        when timeout(5.seconds)
          fail "It goes on"
        end
      end
    end
  end

  it "only says that nothing was sent if that goes for all attempts" do
    with_cluster(1, write_timeout: 300.milliseconds) do |client, nodes|
      node = nodes[0]
      client.get("a")
      answer_with(node) do
        node.close
        FakeNode::Silence::HangUp.as(FakeNode::Answer)
      end
      # Nobody listens any more after the first attempt.
      error = error_of { client.set("a", 1) }
      error.should be_a IO::Error
      error.should_not be_a Tremula::Client::NotSentError
      # This one never gets anywhere.
      {-> { client.set("a", 1).as(Tremula::Value) }, -> { client.pipeline([set]).as(Tremula::Value) }, -> { client.get("a") }}.each { |call| error_of { call.call }.should be_a Tremula::Client::NotSentError }
    end

    with_cluster(2, write_timeout: 300.milliseconds) do |client, nodes|
      client.get("a")
      nodes[1].close
      # One half of it was carried out.
      paths = (0...8).map { |i| "k#{i}" }
      error = error_of { client.pipeline(paths.map { |path| set(path) }) } unless paths.empty?
      (nodes[0].seen.size > 0).should be_true
      error.should_not be_a Tremula::Client::NotSentError
    end
  end
end

describe Tremula::Client do
  it "goes on after a pipeline with something that can't be sent" do
    node = FakeNode.new
    client = Tremula::Client.new("127.0.0.1", node.port)
    events = client.watch("a")
    late = Channel(Tremula::Value).new(1)
    big = Request.new("set", "big", Bytes.new(Tremula::Wire::MAX_FRAME_BYTES))
    code { client.pipeline([set, big, set]) }.should eq "TOOBIG"
    code { client.call(big) }.should eq "TOOBIG"
    code { client.send_no_reply("set", "big", big.value) }.should eq "TOOBIG"
    code { client.subscribe(big) }.should eq "TOOBIG"
    node.ops.should eq ["watch"]

    # Some of them are on their way already. Nobody else gets their answers.
    node.answer = ->(request : Request, _id : UInt16) { sleep 1.millisecond if request.path == "slow0"; request.path.as(FakeNode::Answer) }
    spawn { late.send(client.get("other")) }
    slow = (0...3_000).map { |i| set("slow#{i}") }
    code { client.pipeline(slow + [big]) }.should eq "TOOBIG"
    (node.ops.size > 1_000).should be_true
    late.receive.should eq "other"
    100.times { |i| client.get("k#{i}").should eq "k#{i}" }
    client.pipeline([set("x"), set("y")]).should eq ["x", "y"]
    {client.closed?, events.closed?}.should eq({false, false})
    client.close
    node.close
  end

  it "sends nothing after a part of a request" do
    here, there = UNIXSocket.pair
    socket = BrokenSocket.new(here)
    client = Tremula::Client.new(socket)
    socket.break_after = 10
    error = error_of { client.set("a", "x" * 100) }
    error.should be_a IO::Error
    client.closed?.should be_true
    error_of { client.set("b", 1) }.should be_a Tremula::Client::NotSentError
    there.gets_to_end.bytesize.should eq 10
  end

  it "doesn't use the id of a subscription before the server has let go of it" do
    node = FakeNode.new
    client = Tremula::Client.new("127.0.0.1", node.port)
    go = Channel(Nil).new
    ids = Channel(UInt16).new(200)
    node.answer = ->(request : Request, id : UInt16) do
      ids.send(id) if request.op == "watch"
      go.receive if request.op == "unsubscribe"
      true.as(FakeNode::Answer)
    end
    sub = client.watch("a", buffer_size: 1)
    ids.receive.should eq sub.id
    done = Channel(Bool).new(2)
    2.times { spawn { done.send(client.unsubscribe(sub)) } }
    # Only one of them asks. The other one could end what has the id next.
    done.receive.should be_false
    client.@subscriptions.has_key?(sub.id).should be_true
    go.send(nil)
    done.receive.should be_true
    client.@subscriptions.has_key?(sub.id).should be_false
    node.ops.count("unsubscribe").should eq 1
    client.close
    node.close
  end
end

# Fails like TLS does, with an error that isn't an `IO::Error`, once it has written a few bytes.
private class BrokenSocket < IO
  property break_after : Int32?

  def initialize(@io : IO)
  end

  def read(slice : Bytes) : Int32
    @io.read(slice).to_i32
  end

  def write(slice : Bytes) : Nil
    if count = @break_after
      @io.write(slice[0, count])
      @io.flush
      raise OpenSSL::Error.new("Something went wrong")
    end
    @io.write(slice)
  end

  def flush : Nil
    @io.flush
  end

  def close : Nil
    @io.close
  end
end
