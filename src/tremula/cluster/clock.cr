module Tremula
  module Cluster
    # Milliseconds on a clock that is never adjusted.
    def self.clock : Int64
      (Time.instant - EPOCH).total_milliseconds.to_i64 + 1
    end

    EPOCH = Time.instant
  end
end
