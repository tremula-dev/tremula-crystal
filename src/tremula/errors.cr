module Tremula
  class Error < ::Exception
  end

  class ClientError < Error
    getter code : String
    getter detail : String

    def initialize(@code : String, @detail : String)
      super("#{code} #{detail}")
    end
  end

  class WrongTypeError < ClientError
    def initialize(detail : String)
      super("WRONGTYPE", detail)
    end
  end

  class InvalidPathError < ClientError
    def initialize(detail : String)
      super("INVALIDPATH", detail)
    end
  end

  class OutOfMemoryError < ClientError
    def initialize(detail : String = "OOM command not allowed when used memory > 'maxmemory'")
      super("OOM", detail)
    end
  end
end
