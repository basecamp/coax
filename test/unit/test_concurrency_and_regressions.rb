# frozen_string_literal: true

require_relative "../test_helper"

class ConcurrencyAndRegressionsTest < Minitest::Test
  include WsTestHelper
  class FastChannel < Coax::ChannelBase
    def subscribed
      stream_from "room:#{params['room']}"
    end
  end

  class PinnedCallbackChannel < Coax::ChannelBase
    def subscribed
      stream_from("alerts:#{params['room']}") do |msg|
        transmit(alert: msg)
      end
    end
  end

  class LifecycleConnection < Coax::ConnectionBase
    class << self
      attr_accessor :connect_delay, :reject_connect, :events, :mutex
    end

    def connect
      self.class.mutex.synchronize { self.class.events << [:connect_start, coax_record.conn_id] }
      sleep(self.class.connect_delay) if self.class.connect_delay.to_f > 0
      reject_unauthorized_connection if self.class.reject_connect
      self.class.mutex.synchronize { self.class.events << [:connect_end, coax_record.conn_id] }
    end

    def disconnect
      self.class.mutex.synchronize { self.class.events << [:disconnect, coax_record.conn_id] }
    end
  end

  class FakeExternalAdapter
    attr_reader :subscribed, :unsubscribed

    def initialize
      @mutex = Mutex.new
      @subscribed = []
      @unsubscribed = []
      @callbacks = Hash.new { |h, k| h[k] = [] }
    end

    def subscribe(stream, callback)
      @mutex.synchronize do
        @subscribed << stream
        @callbacks[stream] << callback
      end
    end

    def unsubscribe(stream, callback)
      @mutex.synchronize do
        @unsubscribed << stream
        @callbacks[stream].delete(callback)
      end
    end

    def broadcast(stream, payload)
      cbs = @mutex.synchronize { @callbacks[stream].dup }
      cbs.each { |cb| cb.call(payload) }
    end
  end

  def make_engine(workers: 4, io_threads: 2, adapter: nil)
    cfg = Coax::Configuration.new
    cfg.io_threads = io_threads
    cfg.worker_threads = workers
    cfg.heartbeat_interval_ms = 60_000
    cfg.max_connects_per_sec = 0.0
    cfg.max_subscribes_per_sec = 0.0
    Coax::Engine.new(cfg, pubsub_adapter: adapter).start
  end

  def send_masked_json(sock, hash)
    sock.write(ws_client_frame(JSON.generate(hash)))
  end

  def test_pipelined_subscribes_never_dropped_on_attach
    engine = make_engine(workers: 4, io_threads: 2)
    clients = []

    30.times do |i|
      s_sock, c_sock = UNIXSocket.pair
      clients << c_sock
      cid = engine.attach_socket(s_sock, connection_class: Coax::ConnectionBase)
      assert cid, "attach_socket must succeed"

      # Immediately pipeline 4 subscribes before welcome arrives
      4.times do |j|
        ident = JSON.generate(channel: FastChannel.name, room: "#{i}_#{j}")
        send_masked_json(c_sock, command: "subscribe", identifier: ident)
      end
    end

    clients.each do |c_sock|
      frames = []
      5.times { frames << ws_read_json(c_sock, timeout: 3.0) }
      assert_equal 1, frames.count { |f| f && f["type"] == "welcome" }
      assert_equal 4, frames.count { |f| f && f["type"] == "confirm_subscription" }
      c_sock.close
    end

    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 3.0
    while engine.stats[:ruby_connection_records] > 0 && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
      sleep 0.02
    end
    assert_equal 0, engine.stats[:ruby_connection_records]
    assert_equal 0, engine.stats[:hibernated_channels]
  ensure
    clients&.each { |c| c.close rescue nil }
    engine&.stop
  end

  def test_close_during_in_flight_connect_runs_disconnect_after_connect
    LifecycleConnection.connect_delay = 0.06
    LifecycleConnection.reject_connect = false
    LifecycleConnection.events = []
    LifecycleConnection.mutex = Mutex.new

    engine = make_engine(workers: 4, io_threads: 1)
    s_sock, c_sock = UNIXSocket.pair
    cid = engine.attach_socket(s_sock, connection_class: LifecycleConnection)
    assert cid

    # Close peer while Connection#connect is sleeping
    sleep 0.015
    c_sock.close

    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2.0
    while Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
      evts = LifecycleConnection.mutex.synchronize { LifecycleConnection.events.dup }
      break if evts.any? { |e| e[0] == :disconnect }
      sleep 0.01
    end

    evts = LifecycleConnection.mutex.synchronize { LifecycleConnection.events.dup }
    types = evts.map(&:first)
    assert_equal %i[connect_start connect_end disconnect], types
  ensure
    engine&.stop
  end

  def test_rejected_connect_does_not_call_disconnect
    LifecycleConnection.connect_delay = 0.0
    LifecycleConnection.reject_connect = true
    LifecycleConnection.events = []
    LifecycleConnection.mutex = Mutex.new

    engine = make_engine(workers: 2, io_threads: 1)
    s_sock, c_sock = UNIXSocket.pair
    engine.attach_socket(s_sock, connection_class: LifecycleConnection)

    # Read unauthorized disconnect frame and wait for teardown
    frame = ws_read_json(c_sock, timeout: 2.0)
    assert_equal "disconnect", frame["type"]
    assert_equal "unauthorized", frame["reason"]
    c_sock.close
    sleep 0.1

    evts = LifecycleConnection.mutex.synchronize { LifecycleConnection.events.dup }
    refute_includes evts.map(&:first), :disconnect
  ensure
    c_sock&.close rescue nil
    engine&.stop
  end

  def test_pinned_listener_deactivates_upstream_stream_on_unsubscribe_and_close
    adapter = FakeExternalAdapter.new
    engine = make_engine(workers: 2, io_threads: 1, adapter: adapter)

    s_sock, c_sock = UNIXSocket.pair
    engine.attach_socket(s_sock, connection_class: Coax::ConnectionBase)
    welcome = ws_read_json(c_sock, timeout: 2.0)
    assert_equal "welcome", welcome["type"]

    ident = JSON.generate(channel: PinnedCallbackChannel.name, room: "ops")
    send_masked_json(c_sock, command: "subscribe", identifier: ident)
    conf = ws_read_json(c_sock, timeout: 2.0)
    assert_equal "confirm_subscription", conf["type"]

    assert_equal ["alerts:ops"], adapter.subscribed
    assert_equal [], adapter.unsubscribed

    # Broadcast through external adapter -> pinned callback transmits to client
    adapter.broadcast("alerts:ops", JSON.generate(level: "high"))
    msg = ws_read_json(c_sock, timeout: 2.0)
    assert_equal({ "alert" => { "level" => "high" } }, msg["message"])

    # Unsubscribe -> upstream external adapter MUST be unsubscribed!
    send_masked_json(c_sock, command: "unsubscribe", identifier: ident)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2.0
    while adapter.unsubscribed.empty? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
      sleep 0.01
    end
    assert_equal ["alerts:ops"], adapter.unsubscribed

    # Re-subscribe and close socket abruptly -> upstream external adapter MUST also unsubscribe!
    send_masked_json(c_sock, command: "subscribe", identifier: ident)
    conf2 = ws_read_json(c_sock, timeout: 2.0)
    assert_equal "confirm_subscription", conf2["type"]
    assert_equal ["alerts:ops", "alerts:ops"], adapter.subscribed

    c_sock.close
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2.0
    while adapter.unsubscribed.size < 2 && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
      sleep 0.01
    end
    assert_equal ["alerts:ops", "alerts:ops"], adapter.unsubscribed
  ensure
    c_sock&.close rescue nil
    engine&.stop
  end

  def test_concurrent_subscribe_and_abrupt_close_leaves_zero_leaked_channels
    engine = make_engine(workers: 4, io_threads: 2)

    25.times do |i|
      s_sock, c_sock = UNIXSocket.pair
      engine.attach_socket(s_sock, connection_class: Coax::ConnectionBase)
      6.times do |j|
        ident = JSON.generate(channel: FastChannel.name, room: "race_#{i}_#{j}")
        send_masked_json(c_sock, command: "subscribe", identifier: ident)
      end
      # Immediately close while workers are mid-subscribe
      c_sock.close
    end

    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 3.0
    while Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
      st = engine.stats
      break if st[:ruby_connection_records] == 0 && st[:hibernated_channels] == 0 && st[:pinned_channels] == 0
      sleep 0.02
    end

    st = engine.stats
    assert_equal 0, st[:ruby_connection_records]
    assert_equal 0, st[:hibernated_channels]
    assert_equal 0, st[:pinned_channels]
  ensure
    engine&.stop
  end

  def test_reactor_reinitialize_raises
    reactor = Coax::Native::Reactor.new(io_threads: 1)
    err = assert_raises(RuntimeError) { reactor.send(:initialize, io_threads: 1) }
    assert_match(/already initialized/i, err.message)
  end
end
