# frozen_string_literal: true

require_relative "../test_helper"

class OriginTestConn < Coax::ConnectionBase
end

class TestAutoConfiguration < Minitest::Test
  include WsTestHelper

  FakeCableConfig = Struct.new(:worker_pool_size, :allowed_request_origins, :disable_request_forgery_protection, :logger, keyword_init: true)
  FakeRailsConfig = Struct.new(:ractorize, keyword_init: true)
  FakeServer = Struct.new(:config)

  def test_auto_configures_ractors_when_rails_ractorize_is_enabled
    # Disabled by default when Rails config.ractorize is false/unset
    cfg_off = Coax::Configuration.new
    cfg_off.auto_configure!(rails_config: FakeRailsConfig.new(ractorize: false), cpu_count: 8)
    assert_equal 0, cfg_off.ractor_workers
    assert_equal false, cfg_off.ractor_default_channels
    refute cfg_off.detected_ractorize

    # Auto-enabled when Rails config.ractorize = true
    cfg_on = Coax::Configuration.new
    cfg_on.auto_configure!(rails_config: FakeRailsConfig.new(ractorize: true), cpu_count: 8)
    assert_equal 8, cfg_on.ractor_workers
    assert_equal true, cfg_on.ractor_default_channels
    assert cfg_on.detected_ractorize

    # Explicit overrides still win
    cfg_custom = Coax::Configuration.new
    cfg_custom.ractor_workers = 3
    cfg_custom.ractor_default_channels = false
    cfg_custom.auto_configure!(rails_config: FakeRailsConfig.new(ractorize: true), cpu_count: 16)
    assert_equal 3, cfg_custom.ractor_workers
    assert_equal false, cfg_custom.ractor_default_channels
  end

  def test_auto_tunes_from_rails_db_pool_and_machine_limits
    cfg = Coax::Configuration.new
    cable_cfg = FakeCableConfig.new(worker_pool_size: 8)

    # Small container: 5-conn DB pool, 1024 nofile limit, 512 MiB RAM, 4 CPUs
    cfg.auto_configure!(
      cable_config: cable_cfg,
      db_pool_size: 5,
      nofile_limit: 1024,
      cpu_count: 4,
      memory_bytes: 512 * 1024 * 1024
    )

    assert cfg.auto_configured
    # Capped safely below 5-conn DB pool (floor(5 * 0.6) = 3) so HTTP requests never starve
    assert_equal 3, cfg.worker_threads
    # Headroom below RLIMIT_NOFILE=1024 (1024 - 256 = 768)
    assert_equal 768, cfg.max_pending_handshakes
    assert cfg.low_nofile_warning?
    # Stampede rate limits scaled to 5-conn DB pool
    assert_equal 200.0, cfg.max_connects_per_sec
    assert_equal 600.0, cfg.max_subscribes_per_sec
    # Tightened slow-consumer, subscription, and event-queue caps on < 1 GiB RAM
    assert_equal 256 * 1024, cfg.max_write_queue_bytes
    assert_equal 256, cfg.max_subscriptions_per_connection
    assert_equal 16_384, cfg.max_pending_events
  end

  def test_explicit_user_overrides_win_over_auto_configure
    cfg = Coax::Configuration.new
    cfg.worker_threads = 12
    cfg.max_connects_per_sec = 999.0
    cfg.max_write_queue_bytes = 2 * 1024 * 1024

    cfg.auto_configure!(
      cable_config: FakeCableConfig.new(worker_pool_size: 2),
      db_pool_size: 5,
      nofile_limit: 65_536,
      cpu_count: 2,
      memory_bytes: 256 * 1024 * 1024
    )

    assert_equal 12, cfg.worker_threads
    assert_equal 999.0, cfg.max_connects_per_sec
    assert_equal 2 * 1024 * 1024, cfg.max_write_queue_bytes
    # Unset options still auto-tuned
    assert_equal 10_000, cfg.max_pending_handshakes
    refute cfg.low_nofile_warning?
  end

  def test_honors_action_cable_allowed_request_origins
    cfg = Coax::Configuration.new
    cfg.heartbeat_interval_ms = 60_000
    eng = Coax::Engine.new(cfg)
    eng.start

    server = FakeServer.new(
      FakeCableConfig.new(
        allowed_request_origins: ["https://app.example.com", %r{\Ahttps://.*\.trusted\.test\z}],
        disable_request_forgery_protection: false
      )
    )

    # Disallowed origin -> 403 Forbidden BEFORE rack.hijack is even called!
    hijacked = false
    bad_env = {
      "HTTP_UPGRADE" => "websocket",
      "HTTP_CONNECTION" => "Upgrade",
      "HTTP_SEC_WEBSOCKET_KEY" => "dGhlIHNhbXBsZSBub25jZQ==",
      "HTTP_ORIGIN" => "https://evil.attacker.example",
      "rack.hijack" => -> { hijacked = true; nil }
    }
    status, _headers, _body = eng.handle_rack_upgrade(bad_env, connection_class: OriginTestConn, server: server)
    assert_equal 403, status
    refute hijacked

    # Allowed Regexp origin -> succeeds (-1)
    s_srv, s_cli = UNIXSocket.pair
    good_env = bad_env.merge(
      "HTTP_ORIGIN" => "https://sub.trusted.test",
      "rack.hijack" => -> { s_srv }
    )
    status2, _, _ = eng.handle_rack_upgrade(good_env, connection_class: OriginTestConn, server: server)
    assert_equal(-1, status2)
    s_cli.close

    # disable_request_forgery_protection = true -> allows any origin
    open_server = FakeServer.new(FakeCableConfig.new(disable_request_forgery_protection: true))
    s_srv2, s_cli2 = UNIXSocket.pair
    open_env = bad_env.merge("rack.hijack" => -> { s_srv2 })
    status3, _, _ = eng.handle_rack_upgrade(open_env, connection_class: OriginTestConn, server: open_server)
    assert_equal(-1, status3)
    s_cli2.close
  ensure
    eng&.stop
  end
end
