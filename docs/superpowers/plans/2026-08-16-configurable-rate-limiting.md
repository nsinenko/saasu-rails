# Configurable Rate Limiting Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Client-side rate limiting for Saasu's published API limits, configurable by subscription plan, with an optional pluggable counter store so the limits can be enforced across multiple worker processes and servers through a centralised control point (Rails cache / Redis / database — the user chooses).

**Architecture:** A `Saasu::RateLimiter` Faraday middleware installed on the memoized connection in `Saasu::Client` — the single choke point every request flows through (legacy `Saasu`, typed `Saasi`, and the `Saasu::Auth` token posts). Both published limits reduce to one primitive, an atomic counter with expiry: pacing to 1 req/sec claims a counter keyed by the current clock second (sleeping to the next second when the slot is taken), and the daily budget is a counter keyed by the UTC date, checked *before* sending (Saasu's server-side penalty is a 24-hour block, so failing fast client-side with `Saasu::RateLimitError` is strictly better). The counter store is pluggable via `Saasu::Config.rate_limit_store` — any object responding to `increment(key, ttl_seconds) => Integer`. Default is an in-process `MemoryStore`; a shipped `CacheStore` wraps any `ActiveSupport::Cache::Store` with atomic increment (Redis, Memcached) for centralised enforcement; a database-backed store is a documented ~15-line custom implementation. Disabled (a no-op) unless `Saasu::Config.rate_limit_plan` is set — zero behaviour change for existing users.

**Tech Stack:** Ruby, Faraday (~1.x, already a dependency), ActiveSupport (already a dependency), RSpec + WebMock (existing test setup).

**Spec:** https://www.saasu.com/help/api-limits/ — the published limits are copied verbatim into Global Constraints below; there is no separate local spec document.

## Global Constraints

- Published Saasu API limits (source: https://www.saasu.com/help/api-limits/):
  - "API Rate Limits: Maximum 1 request p/sec" — applies to every plan.
  - Daily request limits by plan: Small 4,000 (sic); Growing 3,000; Medium 6,000; Large 8,000; X-Large 20,000 ("upgrade only, not available for purchase").
  - Deliberate deviation: the page's "Small 4,000" is believed to be a typo (a smaller plan should not out-budget Growing), so this client uses **Small 2,000**. The deviation is marked with a comment beside the constant.
  - "When an API daily limit is exceeded then access is blocked for 24 hours from that specific point in time."
- Backwards compatibility: with `rate_limit_plan` unset (the default), behaviour must be identical to today — no sleeping, no counting, no new exceptions. The existing 200-example suite must stay green.
- All HTTP goes through the one memoized Faraday connection built in `Saasu::Client.initialize_connection` (`lib/saasu/client.rb:54-66`) — including the `Saasu::Auth` token/refresh posts that bypass `Client.request` and call `Client.connection.post` directly. The limiter must sit on the connection (middleware), not inside `Client.request`, so auth traffic is counted too.
- Store contract (the extension point for centralised enforcement): `increment(key, ttl_seconds) => Integer` — atomically increment the counter named `key` (creating it at 0 with the given expiry if absent) and return the new value. Everything the limiter does is built on this one method, so a distributed store needs exactly one atomic operation.
- Distributed correctness means wall-clock time (`Time.now`), not monotonic clocks — counter keys must mean the same thing on every host. Hosts are assumed NTP-synced (they are, everywhere Rails runs).
- Spec files map 1:1 to lib files (repo convention): `lib/saasu/rate_limiter.rb` → `spec/rate_limiter_spec.rb` (the store classes live inside `rate_limiter.rb`, so their specs live in `rate_limiter_spec.rb`).
- New error classes follow the existing pattern: subclass `Saasu::Error` (itself a `RuntimeError`) in `lib/saasu/client.rb`, aliased into `Saasi` in `lib/saasi/errors.rb`.
- Known assumption (marked with a `ponytail:` comment): the daily window is treated as a UTC calendar day; Saasu's page says only "daily".
- Run tests with: `bundle exec rspec <file>` from the repo root.

---

### Task 1: Counter stores (`MemoryStore` default + `CacheStore` adapter) and config knobs

**Files:**
- Create: `lib/saasu/rate_limiter.rb` (module skeleton + the two store classes; the limiter logic itself is Task 2)
- Modify: `lib/saasu/config.rb:3` (add `rate_limit_plan` and `rate_limit_store` to the `class_attribute` list)
- Modify: `lib/saasu.rb:3` (require the new file)
- Test: `spec/rate_limiter_spec.rb`

**Interfaces:**
- Consumes: `ActiveSupport::Cache::Store#increment(name, amount, expires_in:)` duck type (any cache is accepted; only atomic-increment stores like Redis/Memcached give cross-process correctness).
- Produces: `Saasu::RateLimiter::MemoryStore#increment(key, ttl) => Integer`, `Saasu::RateLimiter::CacheStore.new(cache)#increment(key, ttl) => Integer`, `Saasu::Config.rate_limit_plan` (Symbol or nil), `Saasu::Config.rate_limit_store` (store object or nil). Task 2 builds the limiter on the `increment(key, ttl)` contract.

- [ ] **Step 1: Write the failing spec**

Create `spec/rate_limiter_spec.rb`:

```ruby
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
```

- [ ] **Step 2: Run the spec to verify it fails**

Run: `bundle exec rspec spec/rate_limiter_spec.rb`
Expected: FAIL with `uninitialized constant Saasu::RateLimiter`.

- [ ] **Step 3: Write the implementation**

Create `lib/saasu/rate_limiter.rb`:

```ruby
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
```

Change `lib/saasu/config.rb:3` to:

```ruby
    class_attribute :username, :password, :file_id, :api_url, :two_factor_code, :scope, :rate_limit_plan, :rate_limit_store
```

Add to `lib/saasu.rb` after line 2 (`require "saasu/constants"`), before `require "saasu/client"`:

```ruby
require "saasu/rate_limiter"
```

(`rate_limiter.rb` references `Saasu::Config` and `Saasu::RateLimitError` only at call time, and `client.rb` references `Saasu::RateLimiter` only when the first connection is built, so this require order is safe.)

- [ ] **Step 4: Run the spec to verify it passes**

Run: `bundle exec rspec spec/rate_limiter_spec.rb`
Expected: PASS, 3 examples, 0 failures.

- [ ] **Step 5: Commit**

```bash
git add lib/saasu/rate_limiter.rb lib/saasu/config.rb lib/saasu.rb spec/rate_limiter_spec.rb
git commit -m "Add pluggable rate-limit counter stores and config knobs"
```

---

### Task 2: `RateLimiter.throttle!` (pacing + daily budget) and `Saasu::RateLimitError`

**Files:**
- Modify: `lib/saasu/rate_limiter.rb` (add `call` and the class-level throttle logic)
- Modify: `lib/saasu/client.rb:16` (add `RateLimitError` beside `NotFoundError`)
- Test: `spec/rate_limiter_spec.rb` (append a `.throttle!` describe block)

**Interfaces:**
- Consumes: the `increment(key, ttl) => Integer` store contract and `Saasu::Config.rate_limit_plan` / `rate_limit_store` from Task 1; `Saasu::Error` from `lib/saasu/client.rb`.
- Produces: `Saasu::RateLimiter.throttle!` (no-op when plan nil; raises `ArgumentError` on unknown plans; raises `Saasu::RateLimitError` when the daily budget is spent; sleeps to enforce 1 req/sec), `Saasu::RateLimiter#call(env)` (Faraday middleware entry point — Task 3 installs it), `Saasu::RateLimitError < Saasu::Error`.

- [ ] **Step 1: Write the failing spec**

Append inside the top-level `describe Saasu::RateLimiter do` block in `spec/rate_limiter_spec.rb`:

```ruby
  describe '.throttle!' do
    before do
      Saasu::Config.rate_limit_plan = :medium
      Saasu::Config.rate_limit_store = Saasu::RateLimiter::MemoryStore.new
      @now = 100.0
      allow(Time).to receive(:now) { Time.at(@now).utc }
      allow(Saasu::RateLimiter).to receive(:sleep) { |s| @now += s }
    end

    after do
      Saasu::Config.rate_limit_plan = nil
      Saasu::Config.rate_limit_store = nil
    end

    it 'is a no-op when no plan is configured' do
      Saasu::Config.rate_limit_plan = nil
      expect(Saasu::Config.rate_limit_store).not_to receive(:increment)

      expect { 2.times { Saasu::RateLimiter.throttle! } }.not_to raise_error
    end

    it 'does not sleep on the first request' do
      Saasu::RateLimiter.throttle!

      expect(Saasu::RateLimiter).not_to have_received(:sleep)
    end

    it 'sleeps to the next second when two requests land in the same second' do
      Saasu::RateLimiter.throttle!
      Saasu::RateLimiter.throttle!

      expect(Saasu::RateLimiter).to have_received(:sleep).with(1.0)
      expect(@now).to eq 101.0
    end

    it 'does not sleep when the previous request is over a second old' do
      Saasu::RateLimiter.throttle!
      @now = 101.5
      Saasu::RateLimiter.throttle!

      expect(Saasu::RateLimiter).not_to have_received(:sleep)
    end

    it 'raises RateLimitError once the daily plan budget is spent' do
      Saasu::Config.rate_limit_plan = :growing

      3_000.times { |i| @now = 100.0 + i; Saasu::RateLimiter.throttle! }

      expect { Saasu::RateLimiter.throttle! }.
        to raise_error(Saasu::RateLimitError, /3000 .*growing/)
    end

    it 'resets the budget on a new UTC day' do
      Saasu::Config.rate_limit_plan = :growing
      3_000.times { |i| @now = 100.0 + i; Saasu::RateLimiter.throttle! }

      @now = 86_500.0 # Time.at(100) is 1970-01-01 UTC; this is the next UTC day

      expect { Saasu::RateLimiter.throttle! }.not_to raise_error
    end

    it 'rejects unknown plans with the list of known ones' do
      Saasu::Config.rate_limit_plan = :enterprise

      expect { Saasu::RateLimiter.throttle! }.
        to raise_error(ArgumentError, /enterprise.*small, growing, medium, large, x_large/m)
    end

    it 'falls back to a shared in-process MemoryStore when no store is configured' do
      Saasu::Config.rate_limit_store = nil

      expect { Saasu::RateLimiter.throttle! }.not_to raise_error
    end
  end

  it 'exposes RateLimitError rescuable as Saasu::Error and RuntimeError' do
    expect(Saasu::RateLimitError.ancestors).to include(Saasu::Error, RuntimeError)
  end
```

- [ ] **Step 2: Run the spec to verify it fails**

Run: `bundle exec rspec spec/rate_limiter_spec.rb`
Expected: the Task 1 store examples still PASS; every `.throttle!` example FAILS with `undefined method 'throttle!'` (and the ancestry example with `uninitialized constant Saasu::RateLimitError`).

- [ ] **Step 3: Write the implementation**

Add to the error section of `lib/saasu/client.rb`, directly after `class NotFoundError < Error; end` (line 16):

```ruby
  # Raised client-side BEFORE a request that would exceed the plan's daily
  # budget — exceeding it server-side gets the account blocked for 24 hours.
  class RateLimitError < Error; end
```

In `lib/saasu/rate_limiter.rb`, add inside `class RateLimiter`, after the store classes:

```ruby
    def call(env)
      self.class.throttle!
      @app.call(env)
    end

    class << self
      def throttle!
        plan = Saasu::Config.rate_limit_plan
        return unless plan

        limit = DAILY_LIMITS.fetch(plan.to_sym) do
          raise ArgumentError,
                "Unknown rate_limit_plan #{plan.inspect}. Known plans: #{DAILY_LIMITS.keys.join(', ')}"
        end

        check_daily_budget!(plan, limit)
        pace!
      end

      private

      def store
        Saasu::Config.rate_limit_store || (@default_store ||= MemoryStore.new)
      end

      def check_daily_budget!(plan, limit)
        day = Time.now.utc.to_date # ponytail: assumes the daily window is a UTC calendar day; Saasu only says "daily"
        count = store.increment("saasu-rl:day:#{day.iso8601}", 172_800)
        return if count <= limit

        raise RateLimitError.new(
          "Daily Saasu API request budget spent (#{limit} requests on the #{plan} plan). " \
          "The counter resets at midnight UTC; exceeding the limit server-side blocks the account for 24 hours.")
      end

      # "Maximum 1 request p/sec": claim the counter for the current clock
      # second; if the slot is already taken (by this or any other process
      # sharing the store), sleep to the next second and try again.
      def pace!
        loop do
          now = Time.now.to_f
          break if store.increment("saasu-rl:sec:#{now.to_i}", 60) <= 1
          sleep(now.floor + 1 - now)
        end
      end
    end
```

- [ ] **Step 4: Run the spec to verify it passes**

Run: `bundle exec rspec spec/rate_limiter_spec.rb`
Expected: PASS, 12 examples, 0 failures.

- [ ] **Step 5: Run the full suite to confirm no behaviour change**

Run: `bundle exec rspec`
Expected: all examples pass (plan is nil everywhere else, so the limiter is a no-op).

- [ ] **Step 6: Commit**

```bash
git add lib/saasu/rate_limiter.rb lib/saasu/client.rb spec/rate_limiter_spec.rb
git commit -m "Enforce the published per-plan API limits through the pluggable store"
```

---

### Task 3: Wire the middleware into the connection + Saasi alias

**Files:**
- Modify: `lib/saasu/client.rb:55-61` (`initialize_connection`)
- Modify: `lib/saasi/errors.rb:4` (alias the new error)
- Test: `spec/client_spec.rb` (append one example), `spec/saasi/errors_spec.rb` if it exists — check with `ls spec/saasi/`; if there is an errors spec, add the alias assertion there instead of in `client_spec.rb`.

**Interfaces:**
- Consumes: `Saasu::RateLimiter` middleware and `.throttle!` from Task 2.
- Produces: every request on `Saasu::Client.connection` (including `Saasu::Auth`'s direct `connection.post` calls) passes through `RateLimiter#call`; `Saasi::RateLimitError` aliased to `Saasu::RateLimitError`.

- [ ] **Step 1: Write the failing specs**

Append inside `describe ".request"` in `spec/client_spec.rb`:

```ruby
    it 'routes every request through the rate limiter middleware' do
      stub_request(:get, 'https://api.saasu.com/clienttest/1?FileId=777').
        to_return(status: 200, body: {}.to_json, headers: {'Content-Type'=>'application/json'})

      expect(Saasu::RateLimiter).to receive(:throttle!).at_least(:once)

      Saasu::Client.request(:get, 'clienttest/1')
    end
```

Add the alias assertion (in the Saasi errors spec if one exists, otherwise at the bottom of `spec/client_spec.rb` outside the `.request` block):

```ruby
  it 'is aliased into the Saasi namespace' do
    expect(Saasi::RateLimitError).to be(Saasu::RateLimitError)
  end
```

- [ ] **Step 2: Run the specs to verify they fail**

Run: `bundle exec rspec spec/client_spec.rb`
Expected: FAIL — `throttle!` never called (middleware not installed) and `uninitialized constant Saasi::RateLimitError`.

Caveat: `Saasu::Client.connection` is memoized in `@@connection` process-wide for the whole suite. The middleware is added inside `initialize_connection`, so once implemented it is present from the first build; no reset mechanism is needed.

- [ ] **Step 3: Install the middleware and add the alias**

In `lib/saasu/client.rb`, inside `initialize_connection`, add one line after `c.request :json`:

```ruby
          c.use Saasu::RateLimiter
```

In `lib/saasi/errors.rb`, after the `TwoFactorRequiredError` alias (line 4):

```ruby
  RateLimitError = Saasu::RateLimitError
```

- [ ] **Step 4: Run the specs to verify they pass**

Run: `bundle exec rspec spec/client_spec.rb`
Expected: PASS.

- [ ] **Step 5: Run the full suite**

Run: `bundle exec rspec`
Expected: all examples pass. (Existing specs leave `rate_limit_plan` nil, so no sleeping or counting occurs anywhere else.)

- [ ] **Step 6: Commit**

```bash
git add lib/saasu/client.rb lib/saasi/errors.rb spec/client_spec.rb
git commit -m "Install the rate limiter on the shared connection and alias its error into Saasi"
```

---

### Task 4: Documentation (including the database-backed store recipe)

**Files:**
- Modify: `docs/getting-started.md` (new "Rate limits" section after the configuration section)
- Modify: `README.md` (one bullet/paragraph in the features or configuration area — read the file first and match its structure)

**Interfaces:**
- Consumes: the public API from Tasks 1–3 (`Config.rate_limit_plan`, `Config.rate_limit_store`, `MemoryStore`, `CacheStore`, `Saasu::RateLimitError`).
- Produces: user-facing docs only; no code in the gem.

- [ ] **Step 1: Add a "Rate limits" section to `docs/getting-started.md`**

Read the file first and place this after the configuration examples, matching the surrounding heading level and code-fence style:

````markdown
## Rate limits

Saasu enforces [API limits](https://www.saasu.com/help/api-limits/): at most
1 request per second, plus a daily request budget set by your subscription
plan. Exceeding the daily budget gets your account blocked for 24 hours.

The client can enforce both limits for you. Set your plan and it will pace
requests to 1/sec (sleeping between calls when needed) and raise
`Saasu::RateLimitError` (also `Saasi::RateLimitError`) *before* sending a
request that would blow the daily budget:

```ruby
Saasu::Config.configure do |config|
  config.rate_limit_plan = :medium # :small, :growing, :medium, :large, :x_large
end
```

Daily budgets: small 2,000 · growing 3,000 · medium 6,000 · large 8,000 ·
x_large 20,000. (Saasu's help page lists Small as 4,000; this client treats
that as a typo, since a smaller plan shouldn't out-budget Growing.) Leave
`rate_limit_plan` unset to disable rate limiting entirely (the default —
existing behaviour is unchanged).

### Sharing the limits across processes and servers

By default the counters live in process memory, which is only correct for a
single process. To enforce the limits globally — multiple workers, multiple
servers — point `rate_limit_store` at a centralised counter store. Any object
responding to `increment(key, ttl_seconds) => Integer` (atomically increment
the counter, creating it with the given expiry if absent, and return the new
value) works.

**Via your Rails cache** — if `Rails.cache` is backed by Redis or Memcached
(both have atomic increments), this is one line and no new infrastructure:

```ruby
Saasu::Config.configure do |config|
  config.rate_limit_plan  = :medium
  config.rate_limit_store = Saasu::RateLimiter::CacheStore.new(Rails.cache)
end
```

(Don't use this with `:memory_store` or `:file_store` — their increments
aren't shared across processes.)

**Via your database** — perfectly adequate for this workload: the store sees
at most one increment per second, far below what any database notices. One
table and one atomic upsert (PostgreSQL shown; MySQL users swap the upsert
for `INSERT ... ON DUPLICATE KEY UPDATE`):

```ruby
# migration
create_table :saasu_rate_limits, id: false do |t|
  t.string   :key,        null: false, index: { unique: true }
  t.integer  :count,      null: false, default: 0
  t.datetime :expires_at, null: false
end
```

```ruby
class SaasuDbRateLimitStore
  def increment(key, ttl)
    connection = ActiveRecord::Base.connection
    connection.delete("DELETE FROM saasu_rate_limits WHERE expires_at < clock_timestamp()")
    connection.select_value(ActiveRecord::Base.sanitize_sql_array([<<~SQL, key: key, ttl: ttl])).to_i
      INSERT INTO saasu_rate_limits (key, count, expires_at)
      VALUES (:key, 1, clock_timestamp() + make_interval(secs => :ttl))
      ON CONFLICT (key) DO UPDATE SET count = saasu_rate_limits.count + 1
      RETURNING count
    SQL
  end
end

Saasu::Config.rate_limit_store = SaasuDbRateLimitStore.new
```

Whichever store you use, hosts must agree on the time (standard NTP sync is
fine) — counter keys are derived from the wall clock.
````

- [ ] **Step 2: Add a mention to `README.md`**

Read `README.md`, find where configuration options or features are listed, and add a sentence in the same style, e.g.:

```markdown
Optional client-side rate limiting matched to Saasu's published per-plan API
limits, with a pluggable counter store (in-process by default; Rails cache,
Redis, or your database for multi-process apps) — set `config.rate_limit_plan`
(see [Getting started](docs/getting-started.md#rate-limits)).
```

- [ ] **Step 3: Run the full suite once more**

Run: `bundle exec rspec`
Expected: all examples pass.

- [ ] **Step 4: Commit**

```bash
git add docs/getting-started.md README.md
git commit -m "Document the configurable plan-based rate limiting and store options"
```

---

## Deliberately out of scope (add only if a real need appears)

- **A shipped ActiveRecord store class** — cross-database upsert syntax (PG/MySQL/SQLite) isn't worth maintaining in the gem when the contract is one method; the docs carry a copy-paste PostgreSQL recipe instead.
- **Custom integer budgets** (`rate_limit_plan = 5_000`) — the published plans cover every documented tier; one `Integer === plan` branch if a negotiated limit ever exists.
- **Configurable requests-per-second** — Saasu documents 1/sec for all plans; it is a constant, not a knob.
- **Mapping a server-side "blocked" response to `RateLimitError`** — Saasu doesn't document which status a blocked account returns; the existing `Saasu::Error` already carries `status` and `body`. Add the mapping once a real response is observed.
- **"Sync activity: max 50 tasks per request"** from the same help page — a payload-shape rule for a sync endpoint this client doesn't batch to, not a rate limit.
