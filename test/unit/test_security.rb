# frozen_string_literal: true

require_relative "../test_helper"

class SecSlowAuthConn < Coax::ConnectionBase
  identified_by :user_id

  def connect
    sleep 0.08
    reject_unauthorized_connection if env["HTTP_X_USER_ID"] == "evil"
    self.user_id = env["HTTP_X_USER_ID"]
  end
end

class SecRevocableConn < Coax::ConnectionBase
  class << self
    attr_accessor :revoked
  end

  def connect
    @ok = true
  end

  def beat
    if self.class.revoked
      coax_record.close(reason: "unauthorized", reconnect: false)
    end
  end
end

class SecTestChannel < Coax::ChannelBase
  ractor_safe!

  class << self
    attr_accessor :subscribed_calls, :action_calls
  end
  self.subscribed_calls = 0
  self.action_calls = 0

  def subscribed
    self.class.subscribed_calls += 1
    stream_from "sec_room"
  end

  def safe_echo(data)
    transmit(ok: data["v"], user: connection.user_id)
  end
end

class SecMainChannel < Coax::ChannelBase
  def subscribed
    stream_from "sec_main"
  end

  def safe_ping
    transmit(pong: true, user: connection.user_id)
  end
end

class TestSecurityHardening < Minitest::Test
  include WsTestHelper

  FakeCableConfig = Struct.new(:allowed_request_origins, :disable_request_forgery_protection, :allow_same_origin_as_host, keyword_init: true)
  FakeServer = Struct.new(:config)

  def test_blocks_arbitrary_constant_instantiation_on_subscribe
    cfg = Coax::Configuration.new
    cfg.heartbeat_interval_ms = 60_000
    eng = Coax::Engine.new(cfg)
    eng.start

    s_srv, s_cli = UNIXSocket.pair
    eng.attach_socket(s_srv, connection_class: SecSlowAuthConn, env: { "HTTP_X_USER_ID" => "ok" })
    assert_equal({ "type" => "welcome" }, ws_read_json(s_cli, timeout: 3.0))

    %w[File IO Object String Dir Kernel ::File NonExistent::Class].each do |bad_const|
      ident = JSON.generate(channel: bad_const)
      s_cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: ident)))
      reply = ws_read_json(s_cli, timeout: 3.0)
      assert_equal({ "identifier" => ident, "type" => "reject_subscription" }, reply,
                   "Expected #{bad_const} to be rejected as a channel")
    end

    s_cli.close
  ensure
    eng&.stop
  end

  def test_blocks_arbitrary_method_invocation_on_main_and_ractor_channels
    cfg = Coax::Configuration.new
    cfg.heartbeat_interval_ms = 60_000
    cfg.ractor_workers = 2
    eng = Coax::Engine.new(cfg)
    eng.start

    s_srv, s_cli = UNIXSocket.pair
    eng.attach_socket(s_srv, connection_class: SecSlowAuthConn, env: { "HTTP_X_USER_ID" => "alice" })
    assert_equal({ "type" => "welcome" }, ws_read_json(s_cli, timeout: 3.0))

    ractor_id = JSON.generate(channel: "SecTestChannel")
    main_id = JSON.generate(channel: "SecMainChannel")

    [ractor_id, main_id].each do |ident|
      s_cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: ident)))
      assert_equal({ "identifier" => ident, "type" => "confirm_subscription" }, ws_read_json(s_cli, timeout: 3.0))
    end

    # Attempt disallowed methods on BOTH Ractor and main-Ractor channels
    %w[send public_send instance_eval subscribed unsubscribed stream_from stop_all_streams exit freeze].each do |bad_action|
      s_cli.write(ws_client_frame(JSON.generate(
        command: "message", identifier: ractor_id, data: JSON.generate(action: bad_action)
      )))
      s_cli.write(ws_client_frame(JSON.generate(
        command: "message", identifier: main_id, data: JSON.generate(action: bad_action)
      )))
    end

    # Legitimate actions still work immediately after blocked attempts
    s_cli.write(ws_client_frame(JSON.generate(
      command: "message", identifier: ractor_id, data: JSON.generate(action: "safe_echo", v: 123)
    )))
    assert_equal({ "ok" => 123, "user" => "alice" }, ws_read_json(s_cli, timeout: 3.0)["message"])

    s_cli.write(ws_client_frame(JSON.generate(
      command: "message", identifier: main_id, data: JSON.generate(action: "safe_ping")
    )))
    assert_equal({ "pong" => true, "user" => "alice" }, ws_read_json(s_cli, timeout: 3.0)["message"])

    s_cli.close
  ensure
    eng&.stop
  end

  def test_pre_auth_connect_gate_blocks_unauthorized_pipelining_and_buffers_authorized
    cfg = Coax::Configuration.new
    cfg.heartbeat_interval_ms = 60_000
    cfg.worker_threads = 4
    eng = Coax::Engine.new(cfg)
    eng.start

    SecTestChannel.subscribed_calls = 0

    # 1. Unauthorized client pipelines subscribe immediately before slow connect finishes
    s_srv, s_cli = UNIXSocket.pair
    eng.attach_socket(s_srv, connection_class: SecSlowAuthConn, env: { "HTTP_X_USER_ID" => "evil" })
    ident = JSON.generate(channel: "SecTestChannel")
    s_cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: ident)))

    disc = ws_read_json(s_cli, timeout: 3.0)
    assert_equal "disconnect", disc["type"]
    assert_equal "unauthorized", disc["reason"]
    assert_equal 0, SecTestChannel.subscribed_calls, "Unauthorized pipelined subscribe must NEVER run!"
    s_cli.close

    # 2. Authorized client pipelines subscribe before slow connect finishes -> safely buffered & replayed
    s_srv2, s_cli2 = UNIXSocket.pair
    eng.attach_socket(s_srv2, connection_class: SecSlowAuthConn, env: { "HTTP_X_USER_ID" => "bob" })
    main_id = JSON.generate(channel: "SecMainChannel")
    s_cli2.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: main_id)))
    s_cli2.write(ws_client_frame(JSON.generate(command: "message", identifier: main_id, data: JSON.generate(action: "safe_ping"))))

    assert_equal({ "type" => "welcome" }, ws_read_json(s_cli2, timeout: 3.0))
    assert_equal({ "identifier" => main_id, "type" => "confirm_subscription" }, ws_read_json(s_cli2, timeout: 3.0))
    assert_equal({ "pong" => true, "user" => "bob" }, ws_read_json(s_cli2, timeout: 3.0)["message"])
    s_cli2.close
  ensure
    eng&.stop
  end

  def test_origin_cswsh_checks_and_ws_version_and_crlf_guard
    cfg = Coax::Configuration.new
    cfg.heartbeat_interval_ms = 60_000
    eng = Coax::Engine.new(cfg)
    eng.start

    server = FakeServer.new(
      FakeCableConfig.new(
        allowed_request_origins: ["https://trusted.example"],
        disable_request_forgery_protection: false,
        allow_same_origin_as_host: true
      )
    )

    base_env = {
      "HTTP_UPGRADE" => "websocket",
      "HTTP_CONNECTION" => "Upgrade",
      "HTTP_SEC_WEBSOCKET_KEY" => "dGhlIHNhbXBsZSBub25jZQ==",
      "HTTP_SEC_WEBSOCKET_VERSION" => "13",
      "HTTP_HOST" => "app.example",
      "rack.url_scheme" => "http",
      "rack.hijack" => -> { raise "must not hijack!" }
    }

    # Missing Origin -> 403
    status, _, _ = eng.handle_rack_upgrade(base_env, connection_class: SecSlowAuthConn, server: server)
    assert_equal 403, status

    # Spoofed X-Forwarded-Host -> still 403!
    spoof_env = base_env.merge("HTTP_ORIGIN" => "http://evil.example", "HTTP_X_FORWARDED_HOST" => "evil.example")
    status2, _, _ = eng.handle_rack_upgrade(spoof_env, connection_class: SecSlowAuthConn, server: server)
    assert_equal 403, status2

    # Invalid Sec-WebSocket-Version -> 400
    bad_ver_env = base_env.merge("HTTP_ORIGIN" => "http://app.example", "HTTP_SEC_WEBSOCKET_VERSION" => "8")
    status3, _, _ = eng.handle_rack_upgrade(bad_ver_env, connection_class: SecSlowAuthConn, server: server)
    assert_equal 400, status3

    # CRLF injection attempt in ws_handshake_response protocol -> rejected!
    assert_raises(RuntimeError) do
      Coax::Native.ws_handshake_response("dGhlIHNhbXBsZSBub25jZQ==", "actioncable-v1-json\r\nX-Evil: 1")
    end
  ensure
    eng&.stop
  end

  def test_overridden_connection_beat_disconnects_revoked_session
    SecRevocableConn.revoked = false
    cfg = Coax::Configuration.new
    cfg.heartbeat_interval_ms = 200
    eng = Coax::Engine.new(cfg)
    eng.start

    s_srv, s_cli = UNIXSocket.pair
    eng.attach_socket(s_srv, connection_class: SecRevocableConn)
    assert_equal({ "type" => "welcome" }, ws_read_json(s_cli, timeout: 3.0))

    # Revoke session -> overridden Connection#beat should disconnect client!
    SecRevocableConn.revoked = true
    disc = ws_read_json(s_cli, timeout: 3.0)
    assert_equal "disconnect", disc["type"]
    assert_equal "unauthorized", disc["reason"]
    s_cli.close
  ensure
    eng&.stop
  end

  def test_subscription_cap_returns_reject_subscription_and_stats_exposes_dropped_events
    cfg = Coax::Configuration.new
    cfg.heartbeat_interval_ms = 60_000
    cfg.max_subscriptions_per_connection = 2
    eng = Coax::Engine.new(cfg)
    eng.start

    s_srv, s_cli = UNIXSocket.pair
    eng.attach_socket(s_srv, connection_class: SecSlowAuthConn, env: { "HTTP_X_USER_ID" => "cap_user" })
    assert_equal({ "type" => "welcome" }, ws_read_json(s_cli, timeout: 3.0))

    id1 = JSON.generate(channel: "SecMainChannel", n: 1)
    id2 = JSON.generate(channel: "SecMainChannel", n: 2)
    id3 = JSON.generate(channel: "SecMainChannel", n: 3)

    s_cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: id1)))
    assert_equal({ "identifier" => id1, "type" => "confirm_subscription" }, ws_read_json(s_cli, timeout: 3.0))

    s_cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: id2)))
    assert_equal({ "identifier" => id2, "type" => "confirm_subscription" }, ws_read_json(s_cli, timeout: 3.0))

    # 3rd subscription exceeds max_subscriptions_per_connection=2 -> cleanly rejected!
    s_cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: id3)))
    assert_equal({ "identifier" => id3, "type" => "reject_subscription" }, ws_read_json(s_cli, timeout: 3.0))

    assert_equal 0, eng.stats[:dropped_events]
    s_cli.close
  ensure
    eng&.stop
  end

  def test_client_cannot_unsubscribe_from_internal_disconnect_channel
    cfg = Coax::Configuration.new
    cfg.heartbeat_interval_ms = 60_000
    eng = Coax::Engine.new(cfg)
    eng.start

    s_srv, s_cli = UNIXSocket.pair
    conn_id = eng.attach_socket(s_srv, connection_class: SecSlowAuthConn, env: { "HTTP_X_USER_ID" => "user_42" })
    assert_equal({ "type" => "welcome" }, ws_read_json(s_cli, timeout: 3.0))

    ident = JSON.generate(channel: "SecMainChannel")
    s_cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: ident)))
    assert_equal({ "identifier" => ident, "type" => "confirm_subscription" }, ws_read_json(s_cli, timeout: 3.0))

    # Attempt to unsubscribe internal/unsubscribed identifiers
    ["__coax_internal__", "action_cable/user_42", JSON.generate(channel: "OtherChannel")].each do |bad_ident|
      s_cli.write(ws_client_frame(JSON.generate(command: "unsubscribe", identifier: bad_ident)))
    end

    # Synchronize by confirming a subsequent message on the subscribed channel is processed
    s_cli.write(ws_client_frame(JSON.generate(
      command: "message", identifier: ident, data: JSON.generate(action: "safe_ping")
    )))
    assert_equal({ "pong" => true, "user" => "user_42" }, ws_read_json(s_cli, timeout: 3.0)["message"])

    # Direct unsubscribe_identifier calls also cannot remove the internal disconnect listener
    eng.unsubscribe_identifier(conn_id, "__coax_internal__")
    eng.unsubscribe_identifier(conn_id, "action_cable/user_42")

    # Server-initiated disconnect must still close the connection
    eng.broadcast("action_cable/user_42", JSON.generate(type: "disconnect", reconnect: false))
    disc = ws_read_json(s_cli, timeout: 3.0)
    assert_equal "disconnect", disc["type"]
    assert_equal "remote", disc["reason"]
    assert_equal false, disc["reconnect"]

    s_cli.close
  ensure
    eng&.stop
  end

  def test_unsubscribe_ignores_unsubscribed_identifier_and_cleans_up_internal_on_close
    adapter = Class.new do
      attr_reader :subscribed_streams, :unsubscribed_streams

      def initialize
        @mutex = Mutex.new
        @callbacks = {}
        @subscribed_streams = []
        @unsubscribed_streams = []
      end

      def subscribe(stream, callback)
        @mutex.synchronize do
          @subscribed_streams << stream
          (@callbacks[stream] ||= []) << callback
        end
      end

      def unsubscribe(stream, callback)
        @mutex.synchronize do
          @unsubscribed_streams << stream
          @callbacks[stream]&.delete(callback)
        end
      end

      def broadcast(stream, payload)
        cbs = @mutex.synchronize { (@callbacks[stream] || []).dup }
        cbs.each { |cb| cb.call(payload) }
      end
    end.new

    cfg = Coax::Configuration.new
    cfg.heartbeat_interval_ms = 60_000
    eng = Coax::Engine.new(cfg, pubsub_adapter: adapter)
    eng.start

    s_srv, s_cli = UNIXSocket.pair
    eng.attach_socket(s_srv, connection_class: SecSlowAuthConn, env: { "HTTP_X_USER_ID" => "user_99" })
    assert_equal({ "type" => "welcome" }, ws_read_json(s_cli, timeout: 3.0))

    assert_includes adapter.subscribed_streams, "action_cable/user_99"

    # Unsubscribing an identifier the client never subscribed to must not call unsubscribe_identifier
    unsub_calls = []
    eng.define_singleton_method(:unsubscribe_identifier) do |cid, ident|
      unsub_calls << [cid, ident]
      super(cid, ident)
    end

    ident = JSON.generate(channel: "SecMainChannel")
    s_cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: ident)))
    assert_equal({ "identifier" => ident, "type" => "confirm_subscription" }, ws_read_json(s_cli, timeout: 3.0))

    s_cli.write(ws_client_frame(JSON.generate(command: "unsubscribe", identifier: "__coax_internal__")))
    s_cli.write(ws_client_frame(JSON.generate(command: "unsubscribe", identifier: JSON.generate(channel: "NeverSubscribed"))))
    s_cli.write(ws_client_frame(JSON.generate(
      command: "message", identifier: ident, data: JSON.generate(action: "safe_ping")
    )))
    assert_equal({ "pong" => true, "user" => "user_99" }, ws_read_json(s_cli, timeout: 3.0)["message"])

    assert_empty unsub_calls
    refute_includes adapter.unsubscribed_streams, "action_cable/user_99"

    # Closing the connection deactivates the upstream internal channel subscription
    s_cli.close
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 3.0
    until adapter.unsubscribed_streams.include?("action_cable/user_99")
      flunk "Expected internal channel stream to deactivate on close" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      sleep 0.01
    end
  ensure
    eng&.stop
  end

  def test_failed_upgrade_does_not_leak_pending_handshake_slot
    cfg = Coax::Configuration.new
    cfg.max_pending_handshakes = 2
    cfg.heartbeat_interval_ms = 60_000
    eng = Coax::Engine.new(cfg)
    eng.start

    failing_env = {
      "REQUEST_METHOD" => "GET",
      "HTTP_UPGRADE" => "websocket",
      "HTTP_CONNECTION" => "Upgrade",
      "HTTP_SEC_WEBSOCKET_KEY" => "dGhlIHNhbXBsZSBub25jZQ==",
      "HTTP_SEC_WEBSOCKET_VERSION" => "13",
      "rack.hijack" => -> { raise IOError, "socket closed mid-upgrade" }
    }

    5.times do
      assert_raises(IOError) { eng.handle_rack_upgrade(failing_env, connection_class: SecSlowAuthConn) }
    end

    assert_equal 0, eng.stats[:pending_handshakes]

    s_srv, s_cli = UNIXSocket.pair
    ok_env = failing_env.merge("HTTP_X_USER_ID" => "ok", "rack.hijack" => -> { s_srv })
    status, _, _ = eng.handle_rack_upgrade(ok_env, connection_class: SecSlowAuthConn)
    assert_equal(-1, status)
    handshake = s_cli.gets("\r\n\r\n")
    assert_includes handshake, "101 Switching Protocols"
    assert_equal({ "type" => "welcome" }, ws_read_json(s_cli, timeout: 3.0))
    s_cli.close
  ensure
    eng&.stop
  end

  def test_connect_rate_limit_sheds_at_upgrade_and_pre_auth_byte_cap_evicts
    cfg = Coax::Configuration.new
    cfg.heartbeat_interval_ms = 60_000
    cfg.max_connects_per_sec = 2.0
    cfg.max_pre_auth_bytes = 256
    eng = Coax::Engine.new(cfg)
    eng.start

    base_env = {
      "REQUEST_METHOD" => "GET",
      "HTTP_UPGRADE" => "websocket",
      "HTTP_CONNECTION" => "Upgrade",
      "HTTP_SEC_WEBSOCKET_KEY" => "dGhlIHNhbXBsZSBub25jZQ==",
      "HTTP_SEC_WEBSOCKET_VERSION" => "13",
      "HTTP_X_USER_ID" => "ok"
    }

    # Burst is 10 for rate < 10; 15 rapid upgrades must shed excess with 503 immediately
    statuses = []
    clients = []
    15.times do
      s_srv, s_cli = UNIXSocket.pair
      status, headers, _ = eng.handle_rack_upgrade(base_env.merge("rack.hijack" => -> { s_srv }), connection_class: SecSlowAuthConn)
      statuses << status
      if status == -1
        clients << s_cli
      else
        assert_includes 1..15, headers["retry-after"].to_i
        s_srv.close
        s_cli.close
      end
    end
    assert_includes statuses, -1
    assert_includes statuses, 503

    # attach_socket also enforces connect rate limit once bucket is drained
    s_srv_rl, s_cli_rl = UNIXSocket.pair
    assert_nil eng.attach_socket(s_srv_rl, connection_class: SecSlowAuthConn, env: { "HTTP_X_USER_ID" => "ok" })
    s_cli_rl.close

    clients.each { |c| c.close rescue nil }
    eng.stop

    # Oversized pre-auth payload (> 256 bytes) before slow connect finishes closes immediately with 1008
    cfg2 = Coax::Configuration.new
    cfg2.heartbeat_interval_ms = 60_000
    cfg2.max_pre_auth_bytes = 256
    eng2 = Coax::Engine.new(cfg2)
    eng2.start

    s_srv2, s_cli2 = UNIXSocket.pair
    eng2.attach_socket(s_srv2, connection_class: SecSlowAuthConn, env: { "HTTP_X_USER_ID" => "ok" })
    big_msg = JSON.generate(command: "subscribe", identifier: JSON.generate(channel: "SecMainChannel", pad: "x" * 300))
    s_cli2.write(ws_client_frame(big_msg))
    assert_equal({ "__close__" => 1008 }, ws_read_json(s_cli2, timeout: 3.0))

    s_cli2.close
  ensure
    eng&.stop
    eng2&.stop
  end

  def test_per_stream_ident_cap_rejects_in_ruby_and_queued_action_runs_before_close
    cfg = Coax::Configuration.new
    cfg.heartbeat_interval_ms = 60_000
    eng = Coax::Engine.new(cfg)
    eng.start

    s_srv, s_cli = UNIXSocket.pair
    eng.attach_socket(s_srv, connection_class: SecSlowAuthConn, env: { "HTTP_X_USER_ID" => "cap_stream" })
    assert_equal({ "type" => "welcome" }, ws_read_json(s_cli, timeout: 3.0))

    # First 16 distinct identifiers on the same stream confirm; 17th is cleanly rejected (not falsely confirmed)
    16.times do |i|
      id = JSON.generate(channel: "SecMainChannel", n: i)
      s_cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: id)))
      assert_equal({ "identifier" => id, "type" => "confirm_subscription" }, ws_read_json(s_cli, timeout: 3.0))
    end
    id17 = JSON.generate(channel: "SecMainChannel", n: 16)
    s_cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: id17)))
    assert_equal({ "identifier" => id17, "type" => "reject_subscription" }, ws_read_json(s_cli, timeout: 3.0))

    # Authenticated message followed immediately by client close still runs the queued action in FIFO order
    ran = Queue.new
    action_chan = Class.new(Coax::ChannelBase) do
      define_method(:record_it) { |data| ran << data["v"] }
    end
    Object.const_set(:SecFifoActionChannel, action_chan) unless defined?(SecFifoActionChannel)
    fifo_id = JSON.generate(channel: "SecFifoActionChannel")
    s_cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: fifo_id)))
    assert_equal({ "identifier" => fifo_id, "type" => "confirm_subscription" }, ws_read_json(s_cli, timeout: 3.0))

    msg_frame = ws_client_frame(JSON.generate(command: "message", identifier: fifo_id, data: JSON.generate(action: "record_it", v: 77)))
    close_frame = ws_client_frame([1000].pack("n"), opcode: 0x8)
    s_cli.write(msg_frame + close_frame)
    s_cli.close

    assert_equal 77, Timeout.timeout(3.0) { ran.pop }
  ensure
    eng&.stop
    Object.send(:remove_const, :SecFifoActionChannel) if defined?(SecFifoActionChannel)
  end

  def test_binary_frame_is_rejected_with_1003_and_invalid_handshake_rejected
    cfg = Coax::Configuration.new
    cfg.heartbeat_interval_ms = 60_000
    eng = Coax::Engine.new(cfg)
    eng.start

    # Non-GET upgrade and invalid Sec-WebSocket-Key rejected with 400
    post_env = {
      "REQUEST_METHOD" => "POST",
      "HTTP_UPGRADE" => "websocket",
      "HTTP_CONNECTION" => "Upgrade",
      "HTTP_SEC_WEBSOCKET_KEY" => "dGhlIHNhbXBsZSBub25jZQ==",
      "HTTP_SEC_WEBSOCKET_VERSION" => "13"
    }
    assert_equal 400, eng.handle_rack_upgrade(post_env, connection_class: SecSlowAuthConn).first

    bad_key_env = post_env.merge("REQUEST_METHOD" => "GET", "HTTP_SEC_WEBSOCKET_KEY" => "not-a-valid-key")
    assert_equal 400, eng.handle_rack_upgrade(bad_key_env, connection_class: SecSlowAuthConn).first

    # Binary frame with non-UTF-8 bytes closes with 1003
    s_srv, s_cli = UNIXSocket.pair
    eng.attach_socket(s_srv, connection_class: SecSlowAuthConn, env: { "HTTP_X_USER_ID" => "ok" })
    assert_equal({ "type" => "welcome" }, ws_read_json(s_cli, timeout: 3.0))

    s_cli.write(ws_client_frame("\xFF\xFE\xFD".b, opcode: 0x2))
    assert_equal({ "__close__" => 1003 }, ws_read_json(s_cli, timeout: 3.0))
    s_cli.close
  ensure
    eng&.stop
  end

  def test_method_defined_identified_by_and_command_callbacks_and_adapter_bridge_resilience
    # Method-defined identified_by (not backed by @ivar) must still wire internal disconnect channel
    method_id_conn = Class.new(Coax::ConnectionBase) do
      identified_by :computed_user

      def computed_user
        "method_user_7"
      end
    end

    # Connection with ActiveSupport-like _command_callbacks
    cmd_calls = []
    cb_conn = Class.new(Coax::ConnectionBase) do
      identified_by :blocked
      define_singleton_method(:_command_callbacks) { [:auth_check] }
      define_method(:connect) do
        self.blocked = (env["HTTP_X_BLOCK_CMD"] == "1")
      end
      define_method(:run_callbacks) do |kind, &blk|
        cmd_calls << kind
        return if blocked
        blk.call
      end
    end

    cfg = Coax::Configuration.new
    cfg.heartbeat_interval_ms = 60_000
    eng = Coax::Engine.new(cfg)
    eng.start

    # 1. Method-defined identified_by receives remote disconnect
    s_srv, s_cli = UNIXSocket.pair
    eng.attach_socket(s_srv, connection_class: method_id_conn)
    assert_equal({ "type" => "welcome" }, ws_read_json(s_cli, timeout: 3.0))
    eng.broadcast("action_cable/method_user_7", JSON.generate(type: "disconnect", reconnect: false))
    disc = ws_read_json(s_cli, timeout: 3.0)
    assert_equal "disconnect", disc["type"]
    assert_equal "remote", disc["reason"]
    s_cli.close

    # 2. Command callbacks execute and can halt commands
    s_srv2, s_cli2 = UNIXSocket.pair
    eng.attach_socket(s_srv2, connection_class: cb_conn, env: { "HTTP_X_BLOCK_CMD" => "1" })
    assert_equal({ "type" => "welcome" }, ws_read_json(s_cli2, timeout: 3.0))
    ident = JSON.generate(channel: "SecMainChannel")
    s_cli2.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: ident)))
    # Should NOT receive confirm_subscription because callback halted
    assert_nil ws_read_json(s_cli2, timeout: 0.25)
    assert_includes cmd_calls, :command
    s_cli2.close

    # 3. AdapterBridge preserves stream counts across async -> external swap & recovers from subscribe failure
    flaky_adapter = Class.new do
      attr_reader :subscribed, :fail_once
      attr_accessor :should_fail

      def initialize
        @subscribed = []
        @should_fail = true
      end

      def subscribe(stream, cb)
        if @should_fail
          @should_fail = false
          raise "transient redis error"
        end
        @subscribed << [stream, cb]
      end

      def unsubscribe(_stream, _cb); end
    end.new

    bridge = Coax::AdapterBridge.new(eng, nil) # Starts on nil (async)
    bridge.on_stream_activated("action_cable/user_1")
    bridge.adapter = flaky_adapter # First subscribe raises and is caught
    assert_empty flaky_adapter.subscribed

    # Subsequent activation succeeds instead of staying poisoned
    bridge.on_stream_activated("action_cable/user_2")
    assert_equal ["action_cable/user_2"], flaky_adapter.subscribed.map(&:first)

    # 4. subscribe_pinned deduplicates repeated (conn_id, stream, ident) registrations
    hits = 0
    eng.subscribe_pinned(999, "dedup_stream", "id_1", ->(_) { hits += 1 }, nil)
    eng.subscribe_pinned(999, "dedup_stream", "id_1", ->(_) { hits += 10 }, nil)
    # Only the replacement entry exists (verified via internal pinned_listeners size == 1)
    assert_equal 1, eng.instance_variable_get(:@pinned_listeners)["dedup_stream"].size
    eng.unsubscribe(999, "dedup_stream", "id_1")
    assert_nil eng.instance_variable_get(:@pinned_listeners)["dedup_stream"]
  ensure
    eng&.stop
  end
end
