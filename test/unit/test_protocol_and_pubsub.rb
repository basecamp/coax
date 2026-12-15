# frozen_string_literal: true

require_relative "../test_helper"

class TestConnection < Coax::ConnectionBase
  identified_by :user_id

  def connect
    uid = env["HTTP_X_USER_ID"]
    reject_unauthorized_connection if uid == "banned"
    self.user_id = uid || "anon"
  end
end

class ChatRoomChannel < Coax::ChannelBase
  def subscribed
    if params["room_id"] == "forbidden"
      reject
      return
    end
    stream_from "room_#{params['room_id']}"
  end

  def speak(data)
    transmit(echo: data["text"], from: connection.user_id)
  end
end

class MockExternalAdapter
  attr_reader :subscriptions, :broadcasts

  def initialize
    @subscriptions = Hash.new { |h, k| h[k] = [] }
    @broadcasts = []
  end

  def subscribe(channel, callback, _success = nil)
    @subscriptions[channel] << callback
  end

  def unsubscribe(channel, callback)
    @subscriptions[channel].delete(callback)
    @subscriptions.delete(channel) if @subscriptions[channel].empty?
  end

  def broadcast(channel, payload)
    @broadcasts << [channel, payload]
    @subscriptions[channel].each { |cb| cb.call(payload) }
  end
end

class TestProtocolAndPubsub < Minitest::Test
  include WsTestHelper

  def setup
    @config = Coax::Configuration.new
    @config.heartbeat_interval_ms = 200
    @engine = Coax::Engine.new(@config)
    @engine.start
  end

  def teardown
    @engine.stop
  end

  def test_rack_upgrade_old_and_new_browser_headers
    s_srv, s_cli = UNIXSocket.pair
    env = {
      "HTTP_UPGRADE" => "WebSocket",
      "HTTP_CONNECTION" => "keep-alive, Upgrade", # Old Firefox / proxy quirk
      "HTTP_SEC_WEBSOCKET_KEY" => "dGhlIHNhbXBsZSBub25jZQ==",
      "HTTP_SEC_WEBSOCKET_PROTOCOL" => "actioncable-v1-json, actioncable-unsupported",
      "HTTP_SEC_WEBSOCKET_EXTENSIONS" => "permessage-deflate; client_max_window_bits",
      "HTTP_X_USER_ID" => "user_42",
      "rack.hijack" => -> { s_srv }
    }

    status, _headers, _body = @engine.handle_rack_upgrade(env, connection_class: TestConnection)
    assert_equal(-1, status)

    # Read HTTP 101 response without over-reading into the following WebSocket welcome frame
    http_resp = +""
    http_resp << s_cli.readpartial(1) until http_resp.end_with?("\r\n\r\n")
    assert_includes http_resp, "HTTP/1.1 101 Switching Protocols"
    assert_includes http_resp, "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
    assert_includes http_resp, "Sec-WebSocket-Protocol: actioncable-v1-json"
    refute_includes http_resp, "Sec-WebSocket-Extensions" # Cleanly declines permessage-deflate

    # Welcome frame arrives
    msg = ws_read_json(s_cli)
    assert_equal({ "type" => "welcome" }, msg)

    # Native C 200ms ActionCable ping heartbeat arrives without Ruby involvement
    ping_msg = ws_read_json(s_cli, skip_pings: false)
    assert_equal "ping", ping_msg["type"]
    assert_kind_of Integer, ping_msg["message"]

    # WebSocket protocol PING -> automatic C PONG
    s_cli.write(ws_client_frame("hello", opcode: 0x9))
    op, payload = nil, nil
    5.times do
      op, payload = ws_read_frame(s_cli)
      break if op == 0xA
    end
    assert_equal 0xA, op
    assert_equal "hello", payload

    s_cli.close
  end

  def test_subscribe_broadcast_fanout_and_rpc_action
    clients = 20.times.map do |i|
      s_srv, s_cli = UNIXSocket.pair
      @engine.attach_socket(s_srv, connection_class: TestConnection, env: { "HTTP_X_USER_ID" => "u#{i}" })
      assert_equal({ "type" => "welcome" }, ws_read_json(s_cli))
      s_cli
    end

    ident = JSON.generate(channel: "ChatRoomChannel", room_id: 7)
    clients.each do |cli|
      cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: ident)))
      assert_equal({ "identifier" => ident, "type" => "confirm_subscription" }, ws_read_json(cli))
    end

    # All 20 clients share 1 interned identifier in C!
    sleep 0.06
    st = @engine.stats
    assert_equal 20, st[:active_connections]
    assert_equal 1, st[:interned_identifiers]
    assert_equal 1, st[:active_streams]

    # Zero-copy broadcast fan-out to all 20 clients
    @engine.broadcast("room_7", { body: "hello coax" })
    clients.each do |cli|
      msg = ws_read_json(cli)
      assert_equal ident, msg["identifier"]
      assert_equal({ "body" => "hello coax" }, msg["message"])
    end

    # RPC action (`speak`) lazily rehydrates hibernated channel & preserves identified_by
    clients.first.write(ws_client_frame(JSON.generate(
      command: "message",
      identifier: ident,
      data: JSON.generate(action: "speak", text: "ping!")
    )))
    reply = ws_read_json(clients.first)
    assert_equal ident, reply["identifier"]
    assert_equal({ "echo" => "ping!", "from" => "u0" }, reply["message"])

    clients.each(&:close)
  end

  def test_reject_unauthorized_connection_and_rejected_subscription
    s_srv, s_cli = UNIXSocket.pair
    @engine.attach_socket(s_srv, connection_class: TestConnection, env: { "HTTP_X_USER_ID" => "banned" })
    disc = ws_read_json(s_cli)
    assert_equal "disconnect", disc["type"]
    assert_equal "unauthorized", disc["reason"]
    assert_equal false, disc["reconnect"]
    s_cli.close

    # Rejected subscription
    s_srv2, s_cli2 = UNIXSocket.pair
    @engine.attach_socket(s_srv2, connection_class: TestConnection, env: { "HTTP_X_USER_ID" => "ok" })
    assert_equal({ "type" => "welcome" }, ws_read_json(s_cli2))
    bad_ident = JSON.generate(channel: "ChatRoomChannel", room_id: "forbidden")
    s_cli2.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: bad_ident)))
    assert_equal({ "identifier" => bad_ident, "type" => "reject_subscription" }, ws_read_json(s_cli2))
    s_cli2.close
  end

  def test_external_adapter_bridge_uses_single_upstream_subscription
    adapter = MockExternalAdapter.new
    eng = Coax::Engine.new(@config, pubsub_adapter: adapter)
    eng.start

    clients = 10.times.map do
      s_srv, s_cli = UNIXSocket.pair
      eng.attach_socket(s_srv, connection_class: TestConnection, env: { "HTTP_X_USER_ID" => "u" })
      assert_equal({ "type" => "welcome" }, ws_read_json(s_cli))
      s_cli
    end

    ident = JSON.generate(channel: "ChatRoomChannel", room_id: 99)
    clients.each do |cli|
      cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: ident)))
      assert_equal({ "identifier" => ident, "type" => "confirm_subscription" }, ws_read_json(cli))
    end

    sleep 0.06
    # 10 local clients -> EXACTLY 1 upstream subscription on Redis/SolidCable!
    assert_equal 1, adapter.subscriptions["room_99"].size

    # Broadcast through external adapter -> fans out in C to all 10 clients
    eng.broadcast("room_99", { via: "redis" })
    clients.each do |cli|
      msg = ws_read_json(cli)
      assert_equal({ "via" => "redis" }, msg["message"])
    end

    # Closing all clients unsubscribes upstream automatically
    clients.each(&:close)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2.0
    sleep 0.02 while adapter.subscriptions.key?("room_99") && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
    refute adapter.subscriptions.key?("room_99")
  ensure
    eng&.stop
  end
end
