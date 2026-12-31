require "socket"
require "file_utils"
require "./spec_helper"

struct LiveUser
  include Crystable::Codable

  @[Crystable::Field(name: "user_id")]
  property id : Int64
  property name : String
  property role : String?

  def initialize(@id : Int64, @name : String, @role : String? = nil)
  end
end

struct LiveCartItem
  include Crystable::Codable

  property sku : String
  property qty : Int32

  def initialize(@sku : String, @qty : Int32)
  end
end

struct LiveSession
  include Crystable::Codable

  property user : LiveUser
  property views : Int64
  property cart : Array(LiveCartItem)
  @[Crystable::Field(name: "created_at")]
  property created_at : Time
  property note : String?

  def initialize(
    @user : LiveUser,
    @views : Int64,
    @cart : Array(LiveCartItem),
    @created_at : Time,
    @note : String? = nil,
  )
  end
end

struct LiveSessionPatch
  include Crystable::Codable

  property note : String

  def initialize(@note : String)
  end
end

private def find_free_port : Int32
  server = TCPServer.new("127.0.0.1", 0)
  port = server.local_address.port
  server.close
  port
end

private def tremula_bin_path : String?
  candidates = [
    ENV["TREMULA_BIN"]?,
    File.expand_path("../../tremula/bin/tremula", __DIR__),
  ].compact
  candidates.find { |path| File::Info.executable?(path) }
end

private def with_live_server(extra_args : Array(String) = [] of String, &)
  bin = tremula_bin_path
  unless bin
    pending! "tremula binary not found; set TREMULA_BIN to run live integration specs"
    return
  end

  port = find_free_port
  args = ["--host", "127.0.0.1", "--port", port.to_s, "--workers", "2"] + extra_args
  proc = Process.new(bin, args, output: Process::Redirect::Close, error: Process::Redirect::Close)

  deadline = Time.instant + 10.seconds
  client : Tremula::Client? = nil
  loop do
    begin
      c = Tremula::Client.new("127.0.0.1", port, connect_timeout: 500.milliseconds)
      c.ping
      client = c
      break
    rescue
      raise "tremula server exited prematurely" if proc.terminated?
      raise "Timed out waiting for tremula server on port #{port}" if Time.instant >= deadline
      sleep 25.milliseconds
    end
  end

  begin
    yield client.not_nil!, port
  ensure
    client.try(&.close) rescue nil
    unless proc.terminated?
      proc.terminate rescue nil
      wait_deadline = Time.instant + 3.seconds
      until proc.terminated? || Time.instant >= wait_deadline
        sleep 20.milliseconds
      end
      proc.signal(Signal::KILL) unless proc.terminated?
    end
    proc.wait rescue nil
  end
end

describe "Live Tremula integration" do
  it "round-trips Crystable::Codable models with surgical mutations and typed reads" do
    with_live_server do |client, _port|
      created = Time.utc(2026, 12, 31, 8, 25, 50)
      session = LiveSession.new(
        user: LiveUser.new(42_i64, "Ada", "admin"),
        views: 1_i64,
        cart: [LiveCartItem.new("pen-9", 3)],
        created_at: created,
      )

      client.set("sessions.s1", session).should be_true
      client.incr("sessions.s1.views", 4_i64).should eq 5_i64
      client.merge("sessions.s1", LiveSessionPatch.new("upgraded")).should be_true

      loaded = client.get("sessions.s1", as: LiveSession)
      loaded.should_not be_nil
      loaded = loaded.not_nil!
      loaded.user.id.should eq 42_i64
      loaded.user.name.should eq "Ada"
      loaded.user.role.should eq "admin"
      loaded.views.should eq 5_i64
      loaded.cart.size.should eq 1
      loaded.cart[0].sku.should eq "pen-9"
      loaded.cart[0].qty.should eq 3
      loaded.created_at.should eq created
      loaded.note.should eq "upgraded"

      loaded_bang = client.get!("sessions.s1", as: LiveSession)
      loaded_bang.views.should eq 5_i64

      client.get("sessions.missing", as: LiveSession).should be_nil
      expect_raises(Tremula::Error, /Path not found/) do
        client.get!("sessions.missing", as: LiveSession)
      end

      # Explicit set_model + compiled Pathological::Plan typed read
      session2 = LiveSession.new(
        user: LiveUser.new(99_i64, "Grace"),
        views: 10_i64,
        cart: [] of LiveCartItem,
        created_at: created,
      )
      client.set_model("sessions.s2", session2).should be_true
      plan = Pathological::Plan.compile("sessions.$0")
      by_plan = client.get!(plan, as: LiveSession, params: ["s2"])
      by_plan.user.id.should eq 99_i64
      by_plan.user.role.should be_nil
      by_plan.views.should eq 10_i64
    end
  end

  it "supports the full Client convenience operation surface" do
    with_live_server do |client, _port|
      # Connection & admin
      client.ping.should eq "pong"
      client.hello["server"].should eq "tremula"
      client.info.has_key?("version").should be_true
      client.metrics.has_key?("total_commands").should be_true

      # Tree, numeric, boolean, expiry & touch
      client.set("app.counter", 10_i64, idle_ttl_ms: 60_000_i64).should be_true
      client.touch("app.counter").should be_true
      client.pttl("app.counter").should be > 0
      client.ttl("app.counter").should be > 0
      client.persist("app.counter").should be_true
      client.pttl("app.counter").should eq -1_i64

      client.incr_float("app.rate", 1.5).should eq 1.5
      client.toggle("app.flag").should be_true
      client.toggle("app.flag").should be_false

      # Memory & dbsize
      client.dbsize.should be >= 1_i64
      client.memory_usage("app.counter").not_nil!.should be > 0_i64
      client.memory_stats.has_key?("used_bytes").should be_true
      client.memory_top(5_i64).should_not be_empty

      # Sharding
      client.shard_set_depth("tenants", 2).should be_true
      client.shard_rules["tenants"].should eq 2_i64
      client.shard_route("tenants.t1.data")["single_shard"].should eq true
      client.shard_stats.should_not be_empty
      client.shard_del_depth("tenants").should be_true

      # Lists & Sets
      client.list_push("app.queue", ["a", "b"]).should eq 2_i64
      client.list_len("app.queue").should eq 2_i64
      client.list_range("app.queue").should eq ["a", "b"]
      client.list_pop("app.queue", left: true).should eq "a"

      client.set_add("app.tags", ["x", "y"]).should eq 2_i64
      client.set_card("app.tags").should eq 2_i64
      client.set_is_member?("app.tags", "x").should be_true
      client.set_members("app.tags").includes?("y").should be_true
      client.set_rem("app.tags", ["x"]).should eq 1_i64

      # Sorted sets
      client.zset_add("app.scores", "alice", 10).should eq 1_i64
      client.zset_add("app.scores", [{"bob", 20}, {"carol", 30}]).should eq 2_i64
      client.zset_card("app.scores").should eq 3_i64
      client.zset_incr("app.scores", "alice", 5.5).should eq 15.5
      client.zset_score("app.scores", "alice").should eq 15.5
      client.zset_rank("app.scores", "alice").should eq 0_i64
      client.zset_range_by_score("app.scores", min: 15, max: 25).size.should eq 2
      client.zset_rem("app.scores", ["bob"]).should eq 1_i64
      client.zset_pop_min("app.scores", 1_i64).size.should eq 1
      client.zset_pop_max("app.scores", 1_i64).size.should eq 1
      client.zset_card("app.scores").should eq 0_i64

      # Streams
      id1 = client.stream_add("app.events", {"kind" => "a"})
      id2 = client.stream_add("app.events", {"kind" => "b"})
      id3 = client.stream_add("app.events", {"kind" => "c"})
      client.stream_len("app.events").should eq 3_i64
      client.stream_group_create("app.events", "g1", start: "0-0").should be_true
      read_entries = client.stream_group_read("app.events", "g1", "c1", count: 2_i64)
      read_entries.size.should eq 2
      client.stream_group_pending("app.events", "g1", consumer: "c1").size.should eq 2
      client.stream_group_ack("app.events", "g1", [id1, id2]).should eq 2_i64
      client.stream_group_pending("app.events", "g1").size.should eq 0
      client.stream_trim("app.events", max_len: 1_i64).should eq 2_i64
      client.stream_len("app.events").should eq 1_i64
      id3.should_not be_empty

      # Bloom, HLL, Time Series, Bitmaps
      client.bloom_add("app.seen", ["u1", "u2"]).should eq 2_i64
      client.bloom_exists?("app.seen", "u1").should be_true
      binfo = client.bloom_info("app.seen").not_nil!
      binfo["count"].should eq 2_i64

      client.hll_add("app.hll1", ["a", "b"]).should be_true
      client.hll_add("app.hll2", ["b", "c"]).should be_true
      client.hll_count("app.hll1").should be >= 2_i64
      client.hll_merge("app.hll_merged", ["app.hll1", "app.hll2"]).should be >= 3_i64

      client.ts_add("app.cpu", 40.0, timestamp_ms: 1_000_i64).size.should eq 2
      client.ts_add("app.cpu", 60.0, timestamp_ms: 2_000_i64).size.should eq 2
      client.ts_len("app.cpu").should eq 2_i64
      client.ts_range("app.cpu", from_ms: 0_i64, to_ms: 3_000_i64).size.should eq 2
      client.ts_latest("app.cpu").not_nil![1].should eq 60.0
      client.ts_aggregate("app.cpu", "avg", 5_000_i64, from_ms: 0_i64, to_ms: 5_000_i64).size.should eq 1

      client.bit_set("app.bits1", 0_i64, 1_i64).should eq 0_i64
      client.bit_set("app.bits1", 3_i64, 1_i64).should eq 0_i64
      client.bit_get("app.bits1", 3_i64).should eq 1_i64
      client.bit_count("app.bits1").should eq 2_i64
      client.bit_set("app.bits2", 3_i64, 1_i64).should eq 0_i64
      client.bit_op("app.bits_and", "and", ["app.bits1", "app.bits2"]).should be >= 1_i64
      client.bit_count("app.bits_and").should eq 1_i64

      # Secondary indexes
      client.set("users.u1", {"email" => "ada@example.com"}).should be_true
      client.index_create("by_email", "users", "email")["name"].should eq "by_email"
      client.index_list.size.should eq 1
      client.index_query("by_email", "ada@example.com").should eq ["users.u1"]
      client.index_drop("by_email").should be_true

      client.flush.should be_true
      client.dbsize.should eq 0_i64
    end
  end

  it "exposes full operation parity and object mapping on ClusterClient" do
    store_dir = File.join(Dir.tempdir, "tremula-crystal-cluster-#{Random::Secure.hex(6)}")
    Dir.mkdir_p(store_dir)
    begin
      extra = [
        "--store", "file://#{store_dir}",
        "--no-journal",
        "--slots", "8",
        "--replication-factor", "1",
        "--write-consistency", "eventual",
      ]
      with_live_server(extra) do |_client, port|
        cluster = Tremula::ClusterClient.new("127.0.0.1", port)
        begin
          created = Time.utc(2026, 12, 31, 9, 0, 0)
          session = LiveSession.new(
            user: LiveUser.new(7_i64, "Linus"),
            views: 0_i64,
            cart: [LiveCartItem.new("kb-1", 1)],
            created_at: created,
          )
          cluster.set("sessions.c1", session, idle_ttl_ms: 60_000_i64).should be_true
          cluster.touch("sessions.c1").should be_true
          cluster.incr("sessions.c1.views").should eq 1_i64

          loaded = cluster.get!("sessions.c1", as: LiveSession)
          loaded.user.name.should eq "Linus"
          loaded.views.should eq 1_i64

          cluster.dbsize.should be >= 1_i64
          cluster.zset_incr("board.main", "p1", 12.5).should eq 12.5
          cluster.zset_card("board.main").should eq 1_i64
          cluster.bloom_add("filters.f1", "item1").should eq 1_i64
          cluster.bloom_info("filters.f1").not_nil!["count"].should eq 1_i64
          cluster.ts_add("metrics.m1", 99.0, timestamp_ms: 1000_i64).size.should eq 2
          cluster.ts_latest("metrics.m1").not_nil![1].should eq 99.0
          cluster.index_create("idx_views", "sessions", "views")["name"].should eq "idx_views"
          cluster.index_list.size.should eq 1
          cluster.index_drop("idx_views").should be_true
          cluster.cluster_topology.has_key?("epoch").should be_true
        ensure
          cluster.close
        end
      end
    ensure
      FileUtils.rm_rf(store_dir)
    end
  end
end
