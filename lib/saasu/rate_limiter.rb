require 'faraday'

module Saasu
  # Client-side enforcement of Saasu's published API limits
  # (https://www.saasu.com/help/api-limits/): max 1 request/sec on every
  # plan, plus a daily request budget that depends on the subscription
  # plan. Enabled by setting Saasu::Config.rate_limit_plan; a no-op when
  # unset, so existing apps are unaffected.
  #
  # Both limits are built on one primitive — an atomic counter with expiry.
  # The counter store is pluggable via Saasu::Config.rate_limit_store: any
  # object responding to `increment(key, ttl_seconds) => Integer`. The
  # default MemoryStore is in-process; point rate_limit_store at CacheStore
  # (or your own store) to share the limits across processes and servers.
  class RateLimiter < Faraday::Middleware
    DAILY_LIMITS = {
      small:   2_000, # the help page says 4,000, believed to be a typo — a smaller plan shouldn't out-budget Growing's 3,000
      growing: 3_000,
      medium:  6_000,
      large:   8_000,
      x_large: 20_000
    }.freeze

    # Default store: correct for a single process, zero configuration.
    class MemoryStore
      def initialize
        @mutex = Mutex.new
        @counters = {} # key => [count, expires_at]
      end

      def increment(key, ttl)
        @mutex.synchronize do
          now = Time.now.to_f
          @counters.delete_if { |_, (_, expires_at)| expires_at <= now }
          entry = (@counters[key] ||= [0, now + ttl])
          entry[0] += 1
        end
      end
    end

    # Centralised store backed by any ActiveSupport::Cache::Store whose
    # increment is atomic (redis_cache_store and mem_cache_store are).
    # Shares the limits across processes and servers:
    #   Saasu::Config.rate_limit_store = Saasu::RateLimiter::CacheStore.new(Rails.cache)
    class CacheStore
      def initialize(cache)
        @cache = cache
      end

      def increment(key, ttl)
        @cache.increment(key, 1, expires_in: ttl)
      end
    end
  end
end
