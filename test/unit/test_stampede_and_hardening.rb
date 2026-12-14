# frozen_string_literal: true

require_relative "../test_helper"

class SlowConnectConn < Coax::ConnectionBase
  def connect
    sleep 0.05
  end
end

class FastConn < Coax::ConnectionBase
end

class FloodChannel < Coax::ChannelBase
  def subscribed
    stream_from "flood"
  end
end

class TestStampedeAndHardening < Minitest::Test
  include WsTestHelper

  def test_overload_shedding_returns_503_with_jittered_retry_after
    cfg = Coax::Configuration.new
    cfg.max_pending_handshakes = 2
    cfg.worker_threads = 1
    eng = Coax::Engine.new(cfg)
    eng.start

    sockets = []
    statuses = []
    retry_afters = []

    6.times do
      s_srv, s_cli = UNIXSocket.pair
      sockets << s_cli
      env = {
        "HTTP_UPGRADE" => "websocket",
        "HTTP_CONNECTION" => "Upgrade",
        "HTTP_SEC_WEBSOCKET_KEY" => "dGhlIHNhbXBsZSBub25jZQ==",
        "rack.hijack" => -> { s_srv }
      }
      status, headers, _body = eng.handle_rack_upgrade(env, connection_class: SlowConnectConn)
      statuses << status
      if status == 503
        retry_afters << headers["retry-after"].to_i
        s_srv.close
      end
    end

    assert_includes statuses, -1  # First 2 admitted
    assert_includes statuses, 503 # Excess shed immediately!
    retry_afters.each { |ra| assert_includes 1..15, ra }
    assert_operator eng.stats[:shed_count], :>=, 1

    sockets.each { |s| s.close rescue nil }
  ensure
    eng&.stop
  end

  def test_graceful_staggered_drain_sends_disconnect_and_close_1001
    cfg = Coax::Configuration.new
    cfg.heartbeat_interval_ms = 60_000
    eng = Coax::Engine.new(cfg)
    eng.start

    clients = 10.times.map do
      s_srv, s_cli = UNIXSocket.pair
      eng.attach_socket(s_srv, connection_class: FastConn)
      assert_equal({ "type" => "welcome" }, ws_read_json(s_cli))
      s_cli
    end

    eng.drain!(timeout: 0.3)

    clients.each do |cli|
      disc = ws_read_json(cli, timeout: 2.0)
      assert_equal "disconnect", disc["type"]
      assert_equal "server_restart", disc["reason"]
      assert_equal true, disc["reconnect"]

      close_frame = ws_read_json(cli, timeout: 2.0)
      assert_equal({ "__close__" => 1001 }, close_frame)
      cli.close
    end
  ensure
    eng&.stop
  end

  def test_slow_consumer_is_evicted_before_oom
    cfg = Coax::Configuration.new
    cfg.max_write_queue_bytes = 16 * 1024 # Tiny 16 KiB cap
    cfg.heartbeat_interval_ms = 60_000
    eng = Coax::Engine.new(cfg)
    eng.start

    s_srv, s_cli = UNIXSocket.pair
    # Shrink kernel receive buffer so socket backs up fast
    s_cli.setsockopt(Socket::SOL_SOCKET, Socket::SO_RCVBUF, 4096) rescue nil
    s_srv.setsockopt(Socket::SOL_SOCKET, Socket::SO_SNDBUF, 4096) rescue nil

    eng.attach_socket(s_srv, connection_class: FastConn)
    assert_equal({ "type" => "welcome" }, ws_read_json(s_cli))

    ident = JSON.generate(channel: "FloodChannel")
    s_cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: ident)))
    assert_equal({ "identifier" => ident, "type" => "confirm_subscription" }, ws_read_json(s_cli))

    # Client stops reading completely while server blasts 8 KiB broadcasts
    big_payload = JSON.generate(pad: "A" * 8192)
    60.times { eng.broadcast_raw("flood", big_payload) }

    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2.0
    sleep 0.02 while eng.stats[:active_connections] > 0 && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline

    st = eng.stats
    assert_equal 0, st[:active_connections]
    assert_operator st[:slow_consumer_drops], :>=, 1
    s_cli.close
  ensure
    eng&.stop
  end
end
