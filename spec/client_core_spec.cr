require "./spec_helper"

private alias Caller = Tremula::Wire::Request::Caller

describe "Tremula client & shared core shard" do
  describe Tremula::ValueHelpers do
    it "coerces nested Crystal literals into Tremula::Value" do
      raw = {
        "user"  => {"id" => 42, "name" => "Ada"},
        "score" => 3.5_f32,
        "tags"  => Set{"vip", "beta"},
        "cart"  => [{"sku" => "pen-9", "qty" => 3}],
      }
      val = Tremula::ValueHelpers.coerce(raw).as(Hash(String, Tremula::Value))
      val["user"].as(Hash(String, Tremula::Value))["id"].should eq 42_i64
      val["score"].should eq 3.5
      val["tags"].as(Set(Tremula::Value)).includes?("vip").should be_true
      val["cart"].as(Array(Tremula::Value))[0].as(Hash(String, Tremula::Value))["qty"].should eq 3_i64
    end
  end

  describe Tremula::Wire do
    it "round-trips frames and CBOR requests including Binary Path IR" do
      plan = Pathological::Plan.compile("sessions.$0.cart[?(@.qty > $1)].sku")
      req = Tremula::Wire::Request.new(
        "get",
        plan_bytes: plan.to_bytes,
        opts: Hash(String, Tremula::Value){"params" => ["s42".as(Tremula::Value), 1_i64.as(Tremula::Value)] of Tremula::Value},
      )
      encoded = Tremula::Wire::Codec.encode_request(req)
      buf = IO::Memory.new
      frame_bytes = Tremula::Wire::Frame.build(buf, Tremula::Wire::FrameType::Request, 7_u16) { |io| io.write(encoded) }

      reader = Tremula::Wire::BufferedFrameReader.new(IO::Memory.new(frame_bytes))
      frame = reader.read_frame.not_nil!
      frame.type.should eq Tremula::Wire::FrameType::Request
      frame.id.should eq 7_u16

      decoded = Tremula::Wire::Codec.decode_request(frame.payload)
      decoded.op.should eq "get"
      decoded.plan_bytes.should eq plan.to_bytes
      decoded.opts.not_nil!["params"].should eq ["s42", 1_i64]
    end
  end

  describe Tremula::Wire::Request::Caller do
    it "never loses an identity" do
      expect_raises(ArgumentError) { Caller.user(nil, "web") }
      callers = [Caller.user({"id" => 1_i64} of String => Tremula::Value, "web"), Caller.user(false), Caller.application("web"), Caller.application, Caller::INTERNAL, Caller::REPAIR, Caller::UNKNOWN]
      callers.each { |one| Caller.from_value(one.to_value).should eq one }
      [
        [Caller::Kind::User.value.to_i64, "web", nil], [Caller::Kind::Application.value.to_i64, "web", 1_i64], [Caller::Kind::User.value.to_i64, "web"],
        [Caller::Kind::Application.value.to_i64, 1_i64, nil], [9_i64, nil, nil], [] of Tremula::Value, nil,
      ].each do |wrong|
        expect_raises(Tremula::ClientError, "Invalid caller") { Caller.from_value(Tremula::ValueHelpers.coerce(wrong)) }
      end
      Tremula::Wire::Request.new("get", "a").caller.unknown?.should be_true
    end
  end

  describe Tremula::IdentifiedClient do
    it "adds the identity to everything" do
      here, there = UNIXSocket.pair
      client = Tremula::Client.new(here)
      expect_raises(ArgumentError, "identity can't be nil") { client.with_identity(nil) }
      seen = Channel(Tremula::Wire::Request).new(100)
      spawn do
        reader = Tremula::Wire::BufferedFrameReader.new(there)
        while frame = reader.read_frame
          request = Tremula::Wire::Codec.decode_request(frame.payload)
          seen.send(request)
          there.write(Tremula::Wire::Frame.build(IO::Memory.new, Tremula::Wire::FrameType::Response, frame.id) { |io| Tremula::Wire::Codec.encode_value(true, io) }) unless frame.id == 0
        end
      rescue IO::Error
      end

      ada = client.with_identity({"user" => 17})
      ada.set("a", 1, ttl_ms: 5_i64)
      ada.call("get", Pathological::Plan.compile("a.$0"), params: ["b"])
      ada.pipeline([Tremula::Wire::Request.new("exists", "a"), Tremula::Wire::Request.new("exists", "b")])
      ada.send_no_reply("incr", "a")
      ada.watch("a")
      ada.live_query("a")
      ada.stream_follow("a")
      ada.call_method("a.b") rescue nil
      9.times do
        request = seen.receive
        request.opts.not_nil!["identity"].should eq({"user" => 17_i64})
        request.opts.not_nil!["ttl_ms"]?.should eq(request.op == "set" ? 5_i64 : nil)
      end
      ada.batch([Tremula::Wire::Request.new("get", "a")]) rescue nil
      batch = seen.receive
      batch.opts.not_nil!["identity"].should eq({"user" => 17_i64})
      batch.value.should eq [["get", "a"]]

      # Only this view has it.
      client.exists?("a")
      seen.receive.opts.should be_nil

      # It counts, whatever a request says, also if that is null.
      {1_i64, nil}.each do |other|
        opts = Hash(String, Tremula::Value){"identity" => other}
        request = Tremula::Wire::Request.new("get", "a", opts: opts)
        ada.call("get", "a", opts: opts)
        ada.call(request)
        ada.pipeline([request])
        ada.send_no_reply("get", "a", opts: opts)
        ada.subscribe(request)
        5.times { seen.receive.opts.should eq({"identity" => {"user" => 17_i64}}) }
        opts.should eq({"identity" => other})
      end
      expect_raises(ArgumentError, "has an identity already") { Tremula::Wire::Request.new("get", "a").with_identity("a").with_identity("b") }

      # Changing the object later doesn't make it somebody else.
      roles = ["reader"] of Tremula::Value
      identity = Hash(String, Tremula::Value){"user" => 17_i64, "roles" => roles, "key" => Bytes[1]}
      view = client.with_identity(identity)
      roles << "admin"
      identity["user"] = 1_i64
      identity["key"].as(Bytes)[0] = 2
      view.exists?("a")
      seen.receive.opts.should eq({"identity" => {"user" => 17_i64, "roles" => ["reader"], "key" => Bytes[1]}})
      client.close
    end
  end

  describe Tremula::ShardRouter do
    it "routes dotted paths and parsed paths consistently" do
      router = Tremula::ShardRouter.new(64, default_depth: 1, depth_rules: {"sessions" => 2})
      dp = Tremula::DottedPath.try_parse("sessions.s42.user.name").not_nil!
      slot, depth = router.route_dotted(dp).not_nil!
      depth.should eq 2
      route = router.route("sessions.s42.user.name")
      route.slot.should eq slot
      route.owner_key.should eq "sessions.s42"
    end
  end

  describe Tremula::Commands::Schema do
    it "takes an identity only for a batch as a whole" do
      operation = Tremula::ValueHelpers.coerce([["get", "a", nil, {"identity" => 1}]])
      expect_raises(Tremula::ClientError, "applies to a batch as a whole") { Tremula::Commands::Schema.validate!(Tremula::Wire::Request.new("batch", value: operation)) }
    end

    it "classifies reads vs writes and validates requests" do
      Tremula::Commands::Schema.writes?(Tremula::Wire::Request.new("set", "a", 1_i64)).should be_true
      Tremula::Commands::Schema.writes?(Tremula::Wire::Request.new("get", "a")).should be_false
      Tremula::Commands::Schema.validate!(Tremula::Wire::Request.new("live_query", "rooms.lobby.users[*]"))
      expect_raises(Tremula::ClientError, /has no option/) do
        Tremula::Commands::Schema.validate!(
          Tremula::Wire::Request.new("live_query", "rooms.lobby", opts: Hash(String, Tremula::Value){"watch_prefix" => "rooms"})
        )
      end
    end
  end

  describe Tremula::Cluster::WriteIds do
    it "tracks oldest unanswered write id and attaches/extracts cleanly" do
      ids = Tremula::Cluster::WriteIds.new("sess1")
      id1 = ids.take
      id2 = ids.take
      id1.oldest.should eq 1_i64
      id2.oldest.should eq 1_i64
      ids.answered(id1)
      id3 = ids.take
      id3.oldest.should eq 2_i64

      req = Tremula::Wire::Request.new("incr", "k")
      attached = id3.attach(req)
      clean, extracted = Tremula::Cluster::WriteId.extract(attached)
      clean.opts.should be_nil
      extracted.should eq id3
    end
  end

  describe Tremula::Cluster::NodeInfo do
    it "serializes and deserializes node metadata" do
      info = Tremula::Cluster::NodeInfo.new("n1~abcd", "n1", "127.0.0.1", 7420, journal: true, formats: 1..1)
      Tremula::Cluster::NodeInfo.from_value(info.id, info.to_value).should eq info
    end
  end
end
