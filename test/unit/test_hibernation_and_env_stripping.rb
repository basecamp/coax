# frozen_string_literal: true

require_relative "../test_helper"

class StrippedConn < Coax::ConnectionBase
  identified_by :user_id

  def connect
    self.user_id = env["HTTP_X_USER_ID"]
  end
end

class RetainedEnvConn < Coax::ConnectionBase
  retain_env!
  identified_by :user_id

  def connect
    self.user_id = env["HTTP_X_USER_ID"]
  end
end

class StatelessChannel < Coax::ChannelBase
  def subscribed
    stream_from "stateless_#{params['id']}"
  end
end

class StatefulChannel < Coax::ChannelBase
  def subscribed
    @counter = 0
    stream_from "stateful_#{params['id']}"
  end

  def inc(_data)
    @counter += 1
    transmit(count: @counter)
  end
end

class CustomCallbackChannel < Coax::ChannelBase
  def subscribed
    stream_from("custom_#{params['id']}") do |raw|
      decoded = JSON.parse(raw)
      transmit(transformed: decoded["v"] * 2)
    end
  end
end

class TestHibernationAndEnvStripping < Minitest::Test
  include WsTestHelper

  def setup
    @config = Coax::Configuration.new
    @config.heartbeat_interval_ms = 60_000
    @engine = Coax::Engine.new(@config)
    @engine.start
  end

  def teardown
    @engine.stop
  end

  def test_tier1_rack_env_stripping_and_retain_env_opt_out
    big_env = {
      "HTTP_X_USER_ID" => "alice",
      "PATH_INFO" => "/cable",
      "REMOTE_ADDR" => "127.0.0.1",
      "HTTP_COOKIE" => "session=" + ("x" * 4096)
    }
    s_srv, s_cli = UNIXSocket.pair
    cid = @engine.attach_socket(s_srv, connection_class: StrippedConn, env: big_env)
    assert_equal({ "type" => "welcome" }, ws_read_json(s_cli))

    rec = @engine.connection_record(cid)
    assert rec.env_stripped
    assert_equal "alice", rec.identifiers[:user_id]
    assert_nil rec.env["HTTP_COOKIE"] # Big cookie header was stripped!
    assert_equal "/cable", rec.env["PATH_INFO"]
    s_cli.close

    # Connection with retain_env! keeps its full env
    s_srv2, s_cli2 = UNIXSocket.pair
    cid2 = @engine.attach_socket(s_srv2, connection_class: RetainedEnvConn, env: big_env)
    assert_equal({ "type" => "welcome" }, ws_read_json(s_cli2))
    rec2 = @engine.connection_record(cid2)
    refute rec2.env_stripped
    assert_equal big_env["HTTP_COOKIE"], rec2.env["HTTP_COOKIE"]
    s_cli2.close
  end

  def test_tier2_stateless_hibernation_vs_stateful_auto_pinning
    s_srv, s_cli = UNIXSocket.pair
    cid = @engine.attach_socket(s_srv, connection_class: StrippedConn, env: { "HTTP_X_USER_ID" => "bob" })
    assert_equal({ "type" => "welcome" }, ws_read_json(s_cli))

    # 1. Stateless channel -> hibernated!
    id1 = JSON.generate(channel: "StatelessChannel", id: 1)
    s_cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: id1)))
    assert_equal({ "identifier" => id1, "type" => "confirm_subscription" }, ws_read_json(s_cli))

    rec = @engine.connection_record(cid)
    assert rec.hibernated_identifiers.key?(id1)
    refute rec.pinned_channels.key?(id1)

    # Broadcast still delivers directly in C
    @engine.broadcast("stateless_1", { ok: true })
    assert_equal({ "identifier" => id1, "message" => { "ok" => true } }, ws_read_json(s_cli))

    # 2. Stateful channel (sets @counter) -> automatically pinned!
    id2 = JSON.generate(channel: "StatefulChannel", id: 2)
    s_cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: id2)))
    assert_equal({ "identifier" => id2, "type" => "confirm_subscription" }, ws_read_json(s_cli))
    assert rec.pinned_channels.key?(id2)

    2.times do |n|
      s_cli.write(ws_client_frame(JSON.generate(
        command: "message", identifier: id2, data: JSON.generate(action: "inc")
      )))
      assert_equal({ "identifier" => id2, "message" => { "count" => n + 1 } }, ws_read_json(s_cli))
    end

    # 3. Custom stream_from callback -> automatically pinned & invoked!
    id3 = JSON.generate(channel: "CustomCallbackChannel", id: 3)
    s_cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: id3)))
    assert_equal({ "identifier" => id3, "type" => "confirm_subscription" }, ws_read_json(s_cli))
    assert rec.pinned_channels.key?(id3)

    @engine.broadcast("custom_3", { v: 21 })
    assert_equal({ "identifier" => id3, "message" => { "transformed" => 42 } }, ws_read_json(s_cli))

    s_cli.close
  end
end
