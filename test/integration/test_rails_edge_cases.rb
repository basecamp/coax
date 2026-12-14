# frozen_string_literal: true

require_relative "../test_helper"
require "net/http"
require "fileutils"

class TestRailsEdgeCases < Minitest::Test
  include WsTestHelper

  APP_PATH = File.expand_path("../dummy/app.rb", __dir__)

  def with_rails_puma(env_overrides = {})
    port = TCPServer.open("127.0.0.1", 0) { |s| s.addr[1] }
    env = {
      "COAX" => "1",
      "ADAPTER" => "async",
      "RACTOR_WORKERS" => "2",
      "HEARTBEAT_MS" => "60000"
    }.merge(env_overrides)

    pid = spawn(
      env,
      RbConfig.ruby, "-e",
      "require #{APP_PATH.inspect}; require 'puma'; require 'puma/launcher'; " \
      "conf = Puma::Configuration.new { |c| c.app(Dummy::Application); c.bind('tcp://127.0.0.1:#{port}'); c.threads(2, 4); c.quiet }; " \
      "Puma::Launcher.new(conf).run",
      out: IO::NULL, err: IO::NULL
    )

    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 12.0
    loop do
      begin
        res = Net::HTTP.get_response(URI("http://127.0.0.1:#{port}/health"))
        break if res.code == "200"
      rescue StandardError
        raise "Puma failed to boot (env=#{env_overrides})" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
        sleep 0.05
      end
    end

    yield port
  ensure
    if pid
      Process.kill("KILL", pid) rescue nil
      Process.waitpid(pid) rescue nil
    end
  end

  def ws_upgrade(port, path: "/cable", headers: {})
    sock = TCPSocket.new("127.0.0.1", port)
    sock.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
    hdr_lines = {
      "Host" => "127.0.0.1:#{port}",
      "Upgrade" => "websocket",
      "Connection" => "keep-alive, Upgrade",
      "Sec-WebSocket-Key" => "dGhlIHNhbXBsZSBub25jZQ==",
      "Sec-WebSocket-Version" => "13",
      "Sec-WebSocket-Protocol" => "actioncable-v1-json, actioncable-unsupported"
    }.merge(headers)

    req = +"GET #{path} HTTP/1.1\r\n"
    hdr_lines.each { |k, v| req << "#{k}: #{v}\r\n" }
    req << "\r\n"
    sock.write(req)

    resp = +""
    while (line = sock.gets("\r\n"))
      resp << line
      break if line == "\r\n"
    end
    [sock, resp]
  end

  def post_json(port, path, hash)
    http = Net::HTTP.new("127.0.0.1", port)
    http.post(path, JSON.generate(hash), { "Content-Type" => "application/json" })
  end

  def get_json(port, path)
    JSON.parse(Net::HTTP.get(URI("http://127.0.0.1:#{port}#{path}")))
  end

  def test_signed_cookies_callbacks_promotion_multistream_model_and_large_frames
    with_rails_puma do |port|
      # 1. Signed cookie auth via Rails controller POST /login -> Cookie on /cable
      login_res = post_json(port, "/login", { user_id: "cookie_carol" })
      assert_equal "200", login_res.code
      cookie_hdr = login_res.get_fields("set-cookie").map { |c| c.split(";").first }.join("; ")
      assert_includes cookie_hdr, "session_user="

      sock, resp = ws_upgrade(port, headers: { "Cookie" => cookie_hdr })
      assert_includes resp, "101 Switching Protocols"
      assert_equal({ "type" => "welcome" }, ws_read_json(sock, timeout: 3.0))

      # Verify signed cookie identity came through on a channel RPC
      chat_id = JSON.generate(channel: "ChatChannel", room: "signed")
      sock.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: chat_id)))
      assert_equal({ "identifier" => chat_id, "type" => "confirm_subscription" }, ws_read_json(sock, timeout: 3.0))

      sock.write(ws_client_frame(JSON.generate(
        command: "message", identifier: chat_id, data: JSON.generate(action: "ping_zero")
      )))
      assert_equal({ "pong" => true, "user" => "cookie_carol" }, ws_read_json(sock, timeout: 3.0)["message"])

      # 2. ActiveSupport on_subscribe & on_unsubscribe on a HIBERNATED channel (Campfire PresenceChannel pattern)
      post_json(port, "/events/clear", {})
      # Rejected room_id=0 must NOT fire on_subscribe
      bad_pres_id = JSON.generate(channel: "PresenceCallbackChannel", room_id: 0)
      sock.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: bad_pres_id)))
      assert_equal({ "identifier" => bad_pres_id, "type" => "reject_subscription" }, ws_read_json(sock, timeout: 3.0))

      pres_id = JSON.generate(channel: "PresenceCallbackChannel", room_id: 42)
      sock.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: pres_id)))
      assert_equal({ "identifier" => pres_id, "type" => "confirm_subscription" }, ws_read_json(sock, timeout: 3.0))

      events = get_json(port, "/events")["events"]
      assert_equal 1, events.count { |e| e["kind"] == "on_subscribe" && e["user"] == "cookie_carol" && e["room_id"] == 42 }

      # Explicit unsubscribe rehydrates hibernated channel & invokes on_unsubscribe!
      sock.write(ws_client_frame(JSON.generate(command: "unsubscribe", identifier: pres_id)))
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2.0
      loop do
        events = get_json(port, "/events")["events"]
        break if events.any? { |e| e["kind"] == "on_unsubscribe" && e["room_id"] == 42 }
        flunk "Expected on_unsubscribe to fire for hibernated channel" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
        sleep 0.02
      end

      # 3. Mid-session promotion from hibernated -> pinned (PromotableChannel)
      promo_id = JSON.generate(channel: "PromotableChannel", id: 9)
      sock.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: promo_id)))
      assert_equal({ "identifier" => promo_id, "type" => "confirm_subscription" }, ws_read_json(sock, timeout: 3.0))

      sock.write(ws_client_frame(JSON.generate(
        command: "message", identifier: promo_id, data: JSON.generate(action: "set_memo", value: "persisted!")
      )))
      assert_equal({ "memo" => "persisted!" }, ws_read_json(sock, timeout: 3.0)["message"])

      sock.write(ws_client_frame(JSON.generate(
        command: "message", identifier: promo_id, data: JSON.generate(action: "get_memo")
      )))
      assert_equal({ "memo" => "persisted!" }, ws_read_json(sock, timeout: 3.0)["message"])

      # 4. Multi-stream stop_stream_from & stop_all_streams
      ms_id = JSON.generate(channel: "MultiStreamChannel", id: 3)
      sock.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: ms_id)))
      assert_equal({ "identifier" => ms_id, "type" => "confirm_subscription" }, ws_read_json(sock, timeout: 3.0))

      post_json(port, "/broadcast", { stream: "multi_a_3", payload: { s: "a1" } })
      assert_equal({ "s" => "a1" }, ws_read_json(sock, timeout: 3.0)["message"])

      sock.write(ws_client_frame(JSON.generate(
        command: "message", identifier: ms_id, data: JSON.generate(action: "drop_a")
      )))
      assert_equal({ "dropped" => "a" }, ws_read_json(sock, timeout: 3.0)["message"])
      sleep 0.05

      # multi_a_3 should be silent, multi_b_3 still delivers!
      post_json(port, "/broadcast", { stream: "multi_a_3", payload: { s: "a2_dropped" } })
      post_json(port, "/broadcast", { stream: "multi_b_3", payload: { s: "b1_ok" } })
      assert_equal({ "s" => "b1_ok" }, ws_read_json(sock, timeout: 3.0)["message"])

      sock.write(ws_client_frame(JSON.generate(
        command: "message", identifier: ms_id, data: JSON.generate(action: "drop_all")
      )))
      assert_equal({ "dropped" => "all" }, ws_read_json(sock, timeout: 3.0)["message"])

      # 5. Model-based stream_for / broadcast_to
      mod_id = JSON.generate(channel: "ModelStreamChannel", id: 77)
      sock.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: mod_id)))
      assert_equal({ "identifier" => mod_id, "type" => "confirm_subscription" }, ws_read_json(sock, timeout: 3.0))

      post_json(port, "/broadcast", { model_id: 77, payload: { model: "ok" } })
      assert_equal({ "model" => "ok" }, ws_read_json(sock, timeout: 3.0)["message"])

      # 6. Pre-encoded coder: nil broadcast (Campfire UnreadRoomsChannel pattern)
      post_json(port, "/broadcast", { stream: "chat_signed", raw: '{"preencoded":true,"emoji":"🔥"}' })
      assert_equal({ "preencoded" => true, "emoji" => "🔥" }, ws_read_json(sock, timeout: 3.0)["message"])

      # 7. Large payload (> 65,535 bytes -> 64-bit WebSocket frame) + special JSON chars
      huge_text = ("hello \"quotes\" \\ backslash \n newline 🚀 " * 2000)
      assert_operator huge_text.bytesize, :>, 65_535
      post_json(port, "/broadcast", { stream: "chat_signed", payload: { big: huge_text } })
      big_msg = ws_read_json(sock, timeout: 5.0)
      assert_equal huge_text, big_msg["message"]["big"]

      # 8. Unknown channel class & malformed JSON do not crash or kill valid subscriptions
      unk_id = JSON.generate(channel: "NonExistentChannel")
      sock.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: unk_id)))
      assert_equal({ "identifier" => unk_id, "type" => "reject_subscription" }, ws_read_json(sock, timeout: 3.0))

      sock.write(ws_client_frame("{not valid json!!!"))
      post_json(port, "/broadcast", { stream: "chat_signed", payload: { still_alive: true } })
      assert_equal({ "still_alive" => true }, ws_read_json(sock, timeout: 3.0)["message"])

      # 9. Fragmented client frame with interleaved PING mid-message
      part_json = JSON.generate(command: "message", identifier: chat_id, data: JSON.generate(action: "ping_zero"))
      half = part_json.bytesize / 2
      sock.write(ws_client_frame(part_json.byteslice(0, half), opcode: 0x1, fin: false))
      sock.write(ws_client_frame("mid-ping", opcode: 0x9, fin: true))
      sock.write(ws_client_frame(part_json.byteslice(half..), opcode: 0x0, fin: true))
      assert_equal({ "pong" => true, "user" => "cookie_carol" }, ws_read_json(sock, timeout: 3.0)["message"])

      # 10. Abrupt socket close triggers Connection#disconnect AND on_unsubscribe on hibernated channel
      pres2_id = JSON.generate(channel: "PresenceCallbackChannel", room_id: 99)
      sock.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: pres2_id)))
      assert_equal({ "identifier" => pres2_id, "type" => "confirm_subscription" }, ws_read_json(sock, timeout: 3.0))
      sock.close

      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 3.0
      loop do
        events = get_json(port, "/events")["events"]
        got_unsub = events.any? { |e| e["kind"] == "on_unsubscribe" && e["room_id"] == 99 }
        got_disc  = events.any? { |e| e["kind"] == "disconnect" && e["user"] == "cookie_carol" }
        break if got_unsub && got_disc
        flunk "Expected on_unsubscribe + disconnect on abrupt close, got #{events.inspect}" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
        sleep 0.03
      end
    end
  end

  def test_origin_forgery_protection_and_protocol_error_codes
    with_rails_puma("CHECK_ORIGIN" => "1") do |port|
      # Disallowed Origin -> 403 Forbidden BEFORE hijack
      bad_sock, bad_resp = ws_upgrade(port, headers: { "Origin" => "http://evil.attacker.test" })
      assert_includes bad_resp, "403 Forbidden"
      bad_sock.close

      # Allowed Origin -> 101 Switching Protocols
      sock, ok_resp = ws_upgrade(port, headers: { "Origin" => "http://allowed.test" })
      assert_includes ok_resp, "101 Switching Protocols"
      assert_equal({ "type" => "welcome" }, ws_read_json(sock, timeout: 3.0))

      # Unmasked client frame -> RFC 6455 §5.1 protocol error 1002
      sock.write([0x81, 0x02, "hi"].pack("CCa2"))
      close_msg = ws_read_json(sock, timeout: 3.0)
      assert_equal({ "__close__" => 1002 }, close_msg)
      sock.close

      # Invalid UTF-8 in text frame -> 1007
      sock2, _ = ws_upgrade(port, headers: { "Origin" => "http://allowed.test" })
      assert_equal({ "type" => "welcome" }, ws_read_json(sock2, timeout: 3.0))
      sock2.write(ws_client_frame("\xFF\xFE\xFD".b, opcode: 0x1))
      close_msg2 = ws_read_json(sock2, timeout: 3.0)
      assert_equal({ "__close__" => 1007 }, close_msg2)
      sock2.close
    end
  end

  def test_real_redis_and_solid_cable_adapters_end_to_end
    # 1. Live Redis adapter with channel_prefix
    if system("which", "redis-server", out: IO::NULL, err: IO::NULL)
      rport = TCPServer.open("127.0.0.1", 0) { |s| s.addr[1] }
      rpid = spawn("redis-server", "--port", rport.to_s, "--save", "", "--appendonly", "no", "--loglevel", "warning",
                   out: IO::NULL, err: IO::NULL)
      sleep 0.2
      begin
        with_rails_puma("ADAPTER" => "redis", "REDIS_URL" => "redis://127.0.0.1:#{rport}/0") do |port|
          sock, _ = ws_upgrade(port, path: "/cable?user_id=redis_u")
          assert_equal({ "type" => "welcome" }, ws_read_json(sock, timeout: 3.0))
          cid = JSON.generate(channel: "ChatChannel", room: "redis_room")
          sock.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: cid)))
          assert_equal({ "identifier" => cid, "type" => "confirm_subscription" }, ws_read_json(sock, timeout: 3.0))
          sleep 0.08
          post_json(port, "/broadcast", { stream: "chat_redis_room", payload: { via: "redis" } })
          assert_equal({ "via" => "redis" }, ws_read_json(sock, timeout: 3.0)["message"])
          sock.close
        end
      ensure
        Process.kill("TERM", rpid) rescue nil
        Process.waitpid(rpid) rescue nil
      end
    end

    # 2. Live SolidCable SQLite3 adapter
    db_path = "/tmp/coax_test_solid_cable_#{Process.pid}.sqlite3"
    begin
      with_rails_puma("ADAPTER" => "solid_cable", "SOLID_CABLE_DB" => db_path) do |port|
        sock, _ = ws_upgrade(port, path: "/cable?user_id=solid_u")
        assert_equal({ "type" => "welcome" }, ws_read_json(sock, timeout: 3.0))
        cid = JSON.generate(channel: "ChatChannel", room: "solid_room")
        sock.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: cid)))
        assert_equal({ "identifier" => cid, "type" => "confirm_subscription" }, ws_read_json(sock, timeout: 3.0))
        sleep 0.08
        post_json(port, "/broadcast", { stream: "chat_solid_room", payload: { via: "solid_cable" } })
        assert_equal({ "via" => "solid_cable" }, ws_read_json(sock, timeout: 3.0)["message"])
        sock.close
      end
    ensure
      FileUtils.rm_f([db_path, "#{db_path}-wal", "#{db_path}-shm"])
    end
  end
end
