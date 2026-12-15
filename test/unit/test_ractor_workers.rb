# frozen_string_literal: true

require_relative "../test_helper"

class RactorTestConn < Coax::ConnectionBase
  identified_by :user_id

  def connect
    self.user_id = env["HTTP_X_USER_ID"] || "anon"
  end
end

class ParallelComputeChannel < Coax::ChannelBase
  ractor_safe!

  def subscribed
    stream_from "compute_#{params['room']}"
  end

  def work(data)
    n = data["n"].to_i
    sum = 0
    n.times { |i| sum += (i * 31) ^ (i >> 2) }
    transmit(
      sum: sum,
      user: connection.user_id,
      ractor_name: Ractor.current.name,
      is_main_ractor: Ractor.current == Ractor.main
    )
  end
end

class MainRactorOnlyChannel < Coax::ChannelBase
  def subscribed
    stream_from "main_only"
  end

  def ping_main(_data)
    transmit(is_main_ractor: Ractor.current == Ractor.main, user: connection.user_id)
  end
end

class ExplicitOptOutChannel < Coax::ChannelBase
  ractor_safe! false

  def subscribed
    stream_from "opt_out"
  end

  def check(_data)
    transmit(is_main_ractor: Ractor.current == Ractor.main)
  end
end

class TestRactorWorkers < Minitest::Test
  include WsTestHelper

  def test_hybrid_ractor_safe_and_main_ractor_channels
    cfg = Coax::Configuration.new
    cfg.heartbeat_interval_ms = 60_000
    cfg.worker_threads = 2
    cfg.ractor_workers = 4
    eng = Coax::Engine.new(cfg)
    eng.start

    assert_equal 4, eng.stats[:ractor_workers]

    # Connect 8 clients so sharding spans multiple Ractors
    clients = 8.times.map do |i|
      s_srv, s_cli = UNIXSocket.pair
      eng.attach_socket(s_srv, connection_class: RactorTestConn, env: { "HTTP_X_USER_ID" => "player_#{i}" })
      assert_equal({ "type" => "welcome" }, ws_read_json(s_cli))
      s_cli
    end

    par_ident = JSON.generate(channel: "ParallelComputeChannel", room: 1)
    main_ident = JSON.generate(channel: "MainRactorOnlyChannel")

    clients.each do |cli|
      cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: par_ident)))
      assert_equal({ "identifier" => par_ident, "type" => "confirm_subscription" }, ws_read_json(cli))
      cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: main_ident)))
      assert_equal({ "identifier" => main_ident, "type" => "confirm_subscription" }, ws_read_json(cli))
    end

    # Send CPU work to `ractor_safe!` channel across all 8 clients
    clients.each do |cli|
      cli.write(ws_client_frame(JSON.generate(
        command: "message",
        identifier: par_ident,
        data: JSON.generate(action: "work", n: 500)
      )))
    end

    ractor_names = []
    clients.each_with_index do |cli, i|
      reply = ws_read_json(cli, timeout: 5.0)
      assert_equal par_ident, reply["identifier"]
      msg = reply["message"]
      assert_equal false, msg["is_main_ractor"], "Expected ractor_safe! channel to execute off main Ractor"
      assert_equal "player_#{i}", msg["user"]
      assert_kind_of Integer, msg["sum"]
      ractor_names << msg["ractor_name"]
    end
    assert_operator ractor_names.uniq.size, :>=, 2, "Expected work to fan out across multiple Ractors"

    # Normal (non-ractor_safe) channel still runs on main Ractor
    clients.first.write(ws_client_frame(JSON.generate(
      command: "message",
      identifier: main_ident,
      data: JSON.generate(action: "ping_main")
    )))
    main_reply = ws_read_json(clients.first, timeout: 5.0)
    assert_equal true, main_reply["message"]["is_main_ractor"]
    assert_equal "player_0", main_reply["message"]["user"]

    clients.each(&:close)
  ensure
    eng&.stop
  end

  def test_ractor_default_channels_runs_unannotated_channels_in_ractors_and_respects_opt_out
    require "timeout"
    Timeout.timeout(15) do
      cfg = Coax::Configuration.new
      cfg.heartbeat_interval_ms = 60_000
      cfg.auto_configure!(ractorize: true, cpu_count: 2)
      eng = Coax::Engine.new(cfg)
      $stderr.puts "[ractor-diag] starting eng (ractor_workers=#{cfg.ractor_workers} default=#{cfg.ractor_default_channels})"
      eng.start
      $stderr.puts "[ractor-diag] eng started"

      s_srv, s_cli = UNIXSocket.pair
      eng.attach_socket(s_srv, connection_class: RactorTestConn, env: { "HTTP_X_USER_ID" => "r_user" })
      assert_equal({ "type" => "welcome" }, ws_read_json(s_cli))
      $stderr.puts "[ractor-diag] got welcome"

      # Unannotated channel runs on Ractor automatically when ractorize: true
      id1 = JSON.generate(channel: "MainRactorOnlyChannel")
      s_cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: id1)))
      assert_equal({ "identifier" => id1, "type" => "confirm_subscription" }, ws_read_json(s_cli))
      $stderr.puts "[ractor-diag] got confirm1"
      s_cli.write(ws_client_frame(JSON.generate(command: "message", identifier: id1, data: JSON.generate(action: "ping_main"))))
      reply1 = ws_read_json(s_cli, timeout: 5.0)
      $stderr.puts "[ractor-diag] reply1=#{reply1.inspect}"
      assert_equal false, reply1["message"]["is_main_ractor"]

      # Channel with `ractor_safe! false` stays on Ractor.main
      id2 = JSON.generate(channel: "ExplicitOptOutChannel")
      s_cli.write(ws_client_frame(JSON.generate(command: "subscribe", identifier: id2)))
      assert_equal({ "identifier" => id2, "type" => "confirm_subscription" }, ws_read_json(s_cli))
      s_cli.write(ws_client_frame(JSON.generate(command: "message", identifier: id2, data: JSON.generate(action: "check"))))
      reply2 = ws_read_json(s_cli, timeout: 5.0)
      $stderr.puts "[ractor-diag] reply2=#{reply2.inspect}"
      assert_equal true, reply2["message"]["is_main_ractor"]

      s_cli.close
    ensure
      $stderr.puts "[ractor-diag] stopping eng"
      eng&.stop
      $stderr.puts "[ractor-diag] eng stopped"
    end
  end
end
