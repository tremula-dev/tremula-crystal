require "./spec_helper"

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
