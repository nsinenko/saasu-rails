require 'spec_helper'

describe Saasu::RateLimiter do
  describe Saasu::RateLimiter::MemoryStore do
    it 'counts per key and returns the new value' do
      store = described_class.new

      expect(store.increment('a', 60)).to eq 1
      expect(store.increment('a', 60)).to eq 2
      expect(store.increment('b', 60)).to eq 1
    end

    it 'expires keys after their ttl' do
      store = described_class.new
      now = 100.0
      allow(Time).to receive(:now) { Time.at(now) }

      store.increment('a', 60)
      now = 161.0

      expect(store.increment('a', 60)).to eq 1
    end
  end

  describe Saasu::RateLimiter::CacheStore do
    it 'delegates to the cache increment with an expiry' do
      cache = double('cache')
      expect(cache).to receive(:increment).with('k', 1, expires_in: 60).and_return(3)

      expect(described_class.new(cache).increment('k', 60)).to eq 3
    end
  end
end
