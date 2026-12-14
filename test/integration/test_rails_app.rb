# frozen_string_literal: true

require_relative "../test_helper"
require "net/http"
require "digest"

class TestRailsAppIntegration < Minitest::Test
  include WsTestHelper

  def ws_connect_http(port, user_id: "alice")
    sock = TCPSocket.new("127.0.0.1", port)
    sock.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
    req = "GET /cable?user_id=#{user_id} HTTP/1.1\r\n" \
          "Host: 127.0.0.1:#{port}\r\n" \
          "Upgrade: websocket\r\n" \
          "Connection: keep-alive, Upgrade\r\n" \
          "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" \
          "Sec-WebSocket-Version: 13\r\n" \
          "Sec-WebSocket-Protocol: actioncable-v1-json, actioncable-unsupported\r\n" \
          "\r\n"
    sock.write(req)
    resp = +""
    while (line = sock.gets("\r\n"))
      resp << line
      break if line == "\r\n"
    end
    [sock, resp]
  end

  def test_full_rails_8_puma_app_all_four_channels
    port = TCPServer.open("127.0.0.1", 0) { |s| s.addr[1] }
    app_path = File.expand_path("../dummy/app.rb", __dir__)

    pid = spawn(
      { "COAX" => "1", "ADAPTER" => "async", "RACTOR_WORKERS" => "2" },
      RbConfig.ruby, "-e",
      "require #{app_path.inspect}; require 'puma'; require 'puma/launcher'; " \
      "conf = Puma::Configuration.new { |c| c.app(Dummy::Application); c.bind('tcp://127.0.0.1:#{port}'); c.threads(2, 4); c.quiet }; " \
      "Puma::Launcher.new(conf).run",
      out: IO::NULL, err: IO::NULL
    )

    # Wait for Puma to boot
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 10.0
    loop do
      begin
        res = Net::HTTP.get_response(URI("http://127.0.0.1:#{port}/health"))
        break if res.code == "200"
      rescue StandardError
        raise "Puma failed to boot" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
        sleep 0.05
      end
    end

    # 1. Unauthorized connection rejected
    bad_sock, _ = ws_connect_http(port, user_id: "banned")
    disc = ws_read_json(bad_sock, timeout: 3.0)
    assert_equal "disconnect", disc["type"]
    assert_equal "unauthorized", disc["reason"]
    bad_sock.close

    # 2. Normal client connects over HTTP/1.1 Upgrade
    sock, http_resp = ws_connect_http(port, user_id: "alice")
    assert_includes http_resp, "101 Switching Protocols"
    assert_includes http_resp, "Sec-WebSocket-Protocol: actioncable-v1-json"
    assert_equal({ "type" => "welcome" }, ws_read_json(sock, timeout: 3.0))

    # Scenario A: Stateless ChatChannel (hibernates + zero-copy broadcast + RPC speak)
    chat_id = JSON.generate(channel: "ChatChannel", room: "lobby")
    sock.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: chat_id)))
    assert_equal({ "identifier" => chat_id, "type" => "confirm_subscription" }, ws_read_json(sock, timeout: 3.0))

    sock.write(ws_client_frame(JSON.generate(
      command: "message", identifier: chat_id, data: JSON.generate(action: "speak", text: "hi rails!")
    )))
    chat_msg = ws_read_json(sock, timeout: 3.0)
    assert_equal({ "text" => "hi rails!", "from" => "alice" }, chat_msg["message"])

    # Scenario B: Stateful CounterChannel (auto-pinned!)
    cnt_id = JSON.generate(channel: "CounterChannel")
    sock.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: cnt_id)))
    assert_equal({ "identifier" => cnt_id, "type" => "confirm_subscription" }, ws_read_json(sock, timeout: 3.0))

    2.times do |n|
      sock.write(ws_client_frame(JSON.generate(
        command: "message", identifier: cnt_id, data: JSON.generate(action: "inc")
      )))
      reply = ws_read_json(sock, timeout: 3.0)
      assert_equal({ "count" => n + 1, "user" => "alice" }, reply["message"])
    end

    # Scenario C: TransformChannel (custom stream_from Ruby callback -> auto-pinned!)
    tr_id = JSON.generate(channel: "TransformChannel", id: 5)
    sock.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: tr_id)))
    assert_equal({ "identifier" => tr_id, "type" => "confirm_subscription" }, ws_read_json(sock, timeout: 3.0))

    http = Net::HTTP.new("127.0.0.1", port)
    http.post("/broadcast", JSON.generate(stream: "transform_5", payload: { v: 21 }), { "Content-Type" => "application/json" })
    tr_msg = ws_read_json(sock, timeout: 3.0)
    assert_equal({ "doubled" => 42 }, tr_msg["message"])

    # Scenario D: ComputeChannel (opt-in ractor_safe! running off main Ractor!)
    cmp_id = JSON.generate(channel: "ComputeChannel")
    sock.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: cmp_id)))
    assert_equal({ "identifier" => cmp_id, "type" => "confirm_subscription" }, ws_read_json(sock, timeout: 3.0))

    sock.write(ws_client_frame(JSON.generate(
      command: "message", identifier: cmp_id, data: JSON.generate(action: "sign", text: "coax")
    )))
    cmp_msg = ws_read_json(sock, timeout: 3.0)["message"]
    assert_equal false, cmp_msg["is_main_ractor"]
    assert_equal "alice", cmp_msg["user"]
    assert_equal Digest::SHA256.hexdigest("coax"), cmp_msg["digest"]

    # Check live /stats: 2 hibernated (ChatChannel, ComputeChannel) + 2 pinned (CounterChannel, TransformChannel)
    stats = JSON.parse(Net::HTTP.get(URI("http://127.0.0.1:#{port}/stats")))
    assert_equal 2, stats["coax"]["hibernated_channels"]
    assert_equal 2, stats["coax"]["pinned_channels"]

    sock.close
  ensure
    if pid
      Process.kill("TERM", pid) rescue nil
      Process.waitpid(pid) rescue nil
    end
  end
end
