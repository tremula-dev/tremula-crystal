require "random/secure"

module Tremula
  # Bounded, lock-free direct-mapped intern table for short structural map keys
  # (e.g. "user", "name", "prefs", "theme", "cart", "sku", "qty").
  #
  # Deduplicating repeated structural keys across thousands of trees drastically
  # reduces the number of live String objects scanned by Boehm GC and avoids
  # allocating key Strings on CBOR map decode. Memory is strictly bounded to
  # `SLOTS` entries of at most `MAX_KEY_BYTES` bytes (~128 KiB worst-case).
  module KeyIntern
    SLOTS         = 4096
    MASK          = SLOTS - 1
    MAX_KEY_BYTES = 32

    private SEED_0 = Random::Secure.rand(UInt64) | 1_u64
    private SEED_1 = Random::Secure.rand(UInt64) | 1_u64

    @@table = Slice(Atomic(String?)).new(SLOTS) { Atomic(String?).new(nil) }

    # Returns an interned String for `slice` without allocating on a cache hit.
    @[AlwaysInline]
    def self.intern_bytes(slice : Bytes) : String
      n = slice.bytesize
      return "" if n == 0
      return String.new(slice) if n > MAX_KEY_BYTES

      idx = (hash_bytes(slice) & MASK.to_u64).to_i32
      slot = @@table.to_unsafe + idx
      if existing = slot.value.get(:acquire)
        return existing if existing.to_slice == slice
      end
      fresh = String.new(slice)
      slot.value.set(fresh, :release)
      fresh
    end

    # Returns an interned String for `key`, reusing a precomputed hash when available.
    @[AlwaysInline]
    def self.intern(key : String, hash : UInt64? = nil) : String
      n = key.bytesize
      return "" if n == 0
      return key if n > MAX_KEY_BYTES

      h = hash || hash_bytes(key.to_slice)
      idx = (h & MASK.to_u64).to_i32
      slot = @@table.to_unsafe + idx
      if existing = slot.value.get(:acquire)
        return existing if existing.same?(key) || existing == key
      end
      slot.value.set(key, :release)
      key
    end

    @[AlwaysInline]
    def self.hash_bytes(bytes : Bytes) : UInt64
      ptr = bytes.to_unsafe
      n = bytes.size
      h = SEED_0 ^ (n.to_u64 &* 0x9e3779b97f4a7c15_u64)
      i = 0
      while i + 8 <= n
        word = (ptr + i).as(Pointer(UInt64)).value
        h ^= word ^ SEED_1
        h &*= 0xbf58476d1ce4e5b9_u64
        h ^= h >> 31
        i &+= 8
      end
      rem = n - i
      if rem >= 4
        word32 = (ptr + i).as(Pointer(UInt32)).value.to_u64
        h ^= word32 ^ SEED_1
        h &*= 0x94d049bb133111eb_u64
        i &+= 4
        rem &-= 4
      end
      if rem > 0
        tail = ptr[i].to_u64
        tail |= (ptr[i + 1].to_u64 << 8) if rem >= 2
        tail |= (ptr[i + 2].to_u64 << 16) if rem == 3
        h ^= tail ^ SEED_1
        h &*= 0xbf58476d1ce4e5b9_u64
      end
      h ^= h >> 33
      h &*= 0xff51afd7ed558ccd_u64
      h ^ (h >> 33)
    end
  end
end
