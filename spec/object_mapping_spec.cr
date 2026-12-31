require "./spec_helper"

struct SpecUser
  include Crystable::Codable

  @[Crystable::Field(name: "user_id")]
  property id : Int64
  property name : String
  property nickname : String?

  def initialize(@id : Int64, @name : String, @nickname : String? = nil)
  end
end

struct SpecCartItem
  include Crystable::Codable

  property sku : String
  property qty : Int32
  property price : Float64

  def initialize(@sku : String, @qty : Int32, @price : Float64)
  end
end

struct SpecSession
  include Crystable::Codable

  property user : SpecUser
  property views : Int64
  property cart : Array(SpecCartItem)
  @[Crystable::Field(name: "created_at")]
  property created_at : Time
  property note : String?

  def initialize(
    @user : SpecUser,
    @views : Int64,
    @cart : Array(SpecCartItem),
    @created_at : Time,
    @note : String? = nil,
  )
  end
end

struct SpecTaggedRecord
  include Crystable::Codable

  property tags : Set(String)
  property updated_at : Time

  def initialize(@tags : Set(String), @updated_at : Time)
  end
end

describe Tremula::ObjectMapper do
  it "round-trips nested Crystable::Codable structs with field aliases, arrays, optionals, and Time" do
    created = Time.utc(2026, 6, 15, 12, 30, 45)
    session = SpecSession.new(
      user: SpecUser.new(42_i64, "Ada", nil),
      views: 7_i64,
      cart: [
        SpecCartItem.new("pen-9", 3, 2.5),
        SpecCartItem.new("book-1", 1, 19.99),
      ],
      created_at: created,
      note: "vip",
    )

    val = Tremula::ObjectMapper.to_value(session).as(Hash(String, Tremula::Value))
    user_map = val["user"].as(Hash(String, Tremula::Value))
    user_map["user_id"].should eq 42_i64
    user_map["name"].should eq "Ada"
    user_map.has_key?("nickname").should be_false
    val["views"].should eq 7_i64
    val["created_at"].should eq "2026-06-15T12:30:45Z"
    val["note"].should eq "vip"

    decoded = Tremula::ObjectMapper.from_value(val, SpecSession)
    decoded.user.id.should eq 42_i64
    decoded.user.name.should eq "Ada"
    decoded.user.nickname.should be_nil
    decoded.views.should eq 7_i64
    decoded.cart.size.should eq 2
    decoded.cart[0].sku.should eq "pen-9"
    decoded.cart[0].qty.should eq 3
    decoded.cart[1].price.should eq 19.99
    decoded.created_at.should eq created
    decoded.note.should eq "vip"
  end

  it "decodes native Tremula Time and Set(Value) fields cleanly into Crystable::Codable structs" do
    ts = Time.utc(2026, 12, 31, 8, 25, 50)
    raw = Hash(String, Tremula::Value){
      "tags"       => Set(Tremula::Value){"alpha", "beta"},
      "updated_at" => ts,
    }

    decoded = Tremula::ObjectMapper.from_value(raw, SpecTaggedRecord)
    decoded.tags.should eq Set{"alpha", "beta"}
    decoded.updated_at.should eq ts
  end

  it "integrates with ValueHelpers.coerce without breaking plain literals" do
    user = SpecUser.new(9_i64, "Grace", "admiral")
    coerced = Tremula::ValueHelpers.coerce(user).as(Hash(String, Tremula::Value))
    coerced["user_id"].should eq 9_i64
    coerced["nickname"].should eq "admiral"

    nested = Tremula::ValueHelpers.coerce({
      "owner" => user,
      "tags"  => Set{"core"},
      "at"    => Time.utc(2026, 1, 1, 0, 0, 0),
    }).as(Hash(String, Tremula::Value))
    nested["owner"].as(Hash(String, Tremula::Value))["user_id"].should eq 9_i64
    nested["tags"].should be_a(Set(Tremula::Value))
    nested["at"].should be_a(Time)
  end
end
