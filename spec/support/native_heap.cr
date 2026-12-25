# How much memory of the C heap, where ngtcp2 and OpenSSL allocate, is in use.
module NativeHeap
  {% if flag?(:darwin) %}
    lib LibMalloc
      struct Stats
        bytes_total : LibC::SizeT
        chunks_used : LibC::SizeT
        bytes_used : LibC::SizeT
        chunks_free : LibC::SizeT
        bytes_free : LibC::SizeT
      end

      fun mstats : Stats
    end

    def self.used : Int64
      LibMalloc.mstats.bytes_used.to_i64
    end
  {% else %}
    lib LibMalloc
      struct Info
        arena : LibC::SizeT
        ordblks : LibC::SizeT
        smblks : LibC::SizeT
        hblks : LibC::SizeT
        hblkhd : LibC::SizeT
        usmblks : LibC::SizeT
        fsmblks : LibC::SizeT
        uordblks : LibC::SizeT
        fordblks : LibC::SizeT
        keepcost : LibC::SizeT
      end

      fun mallinfo2 : Info
    end

    def self.used : Int64
      info = LibMalloc.mallinfo2
      (info.uordblks + info.hblkhd).to_i64
    end
  {% end %}

  # How much the use grows while running the block many times, after it ran
  # often enough for caches to fill.
  def self.growth(times : Int, &) : Int64
    20.times { yield }
    collect
    before = used
    times.times { yield }
    collect
    used - before
  end

  # Finalizers run in the collection after the one that finds the garbage.
  private def self.collect
    3.times { GC.collect }
  end
end
