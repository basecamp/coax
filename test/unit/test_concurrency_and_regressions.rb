# frozen_string_literal: true

require_relative "../test_helper"

class ConcurrencyAndRegressionsTest < Minitest::Test
  include WsTestHelper
  class FastChannel < Coax::ChannelBase
    def subscribed
      stream_from "room:#{params['room']}"
    end

    def boom(_data)
      raise "intentional channel error"
    end

    def slow(_data)
      sleep 0.05
    end
  end

  class PinnedCallbackChannel < Coax::ChannelBase
    def subscribed
      stream_from("alerts:#{params['room']}") do |raw|
        transmit(alert: JSON.parse(raw))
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
      5.times do
        f = ws_read_json(c_sock, timeout: 2.0)
        break unless f
        frames << f
      end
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

  def test_empty_text_frames_and_action_exceptions_do_not_kill_workers
    engine = make_engine(workers: 2, io_threads: 1)
    s1, c1 = UNIXSocket.pair
    engine.attach_socket(s1, connection_class: Coax::ConnectionBase)
    assert_equal "welcome", ws_read_json(c1, timeout: 2.0)["type"]

    ident = JSON.generate(channel: FastChannel.name, room: "boom")
    send_masked_json(c1, command: "subscribe", identifier: ident)
    assert_equal "confirm_subscription", ws_read_json(c1, timeout: 2.0)["type"]

    # Send 6 empty text frames + 4 raising actions (previously 2 empty frames killed all 2 workers)
    6.times { c1.write(ws_client_frame("")) }
    4.times do
      send_masked_json(c1, command: "message", identifier: ident, data: JSON.generate(action: "boom"))
    end
    sleep 0.1

    # New client must still connect & subscribe immediately
    s2, c2 = UNIXSocket.pair
    engine.attach_socket(s2, connection_class: Coax::ConnectionBase)
    assert_equal "welcome", ws_read_json(c2, timeout: 2.0)["type"]
    send_masked_json(c2, command: "subscribe", identifier: ident)
    assert_equal "confirm_subscription", ws_read_json(c2, timeout: 2.0)["type"]
  ensure
    c1&.close rescue nil
    c2&.close rescue nil
    engine&.stop
  end

  def test_junk_subscribe_flood_does_not_stall_new_clients
    cfg = Coax::Configuration.new
    cfg.io_threads = 1
    cfg.worker_threads = 2
    cfg.heartbeat_interval_ms = 60_000
    cfg.max_connects_per_sec = 0.0
    cfg.max_subscribes_per_sec = 300.0
    cfg.max_pending_messages_per_connection = 2_000
    engine = Coax::Engine.new(cfg).start

    s1, c1 = UNIXSocket.pair
    engine.attach_socket(s1, connection_class: Coax::ConnectionBase)
    assert_equal "welcome", ws_read_json(c1, timeout: 2.0)["type"]

    # Flood 500 junk subscribes + 20 oversized identifiers
    junk = ws_client_frame(JSON.generate(command: "subscribe", identifier: "x"))
    500.times { c1.write(junk) }
    oversized = ws_client_frame(JSON.generate(command: "subscribe", identifier: "a" * 5000))
    20.times { c1.write(oversized) }

    # A new client must get welcome & valid subscription promptly (< 1s, not ~9.5s!)
    t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    s2, c2 = UNIXSocket.pair
    engine.attach_socket(s2, connection_class: Coax::ConnectionBase)
    welcome = ws_read_json(c2, timeout: 1.5)
    elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0
    assert_equal "welcome", welcome["type"]
    assert_operator elapsed, :<, 1.0, "Junk subscribe flood stalled new client for #{elapsed}s"

    valid_ident = JSON.generate(channel: FastChannel.name, room: "clean")
    send_masked_json(c2, command: "subscribe", identifier: valid_ident)
    assert_equal "confirm_subscription", ws_read_json(c2, timeout: 1.5)["type"]
  ensure
    c1&.close rescue nil
    c2&.close rescue nil
    engine&.stop
  end

  def test_per_connection_work_queue_cap_evicts_abusive_client
    cfg = Coax::Configuration.new
    cfg.io_threads = 1
    cfg.worker_threads = 1
    cfg.heartbeat_interval_ms = 60_000
    cfg.max_connects_per_sec = 0.0
    cfg.max_subscribes_per_sec = 0.0
    cfg.max_pending_messages_per_connection = 6
    engine = Coax::Engine.new(cfg).start

    s1, c1 = UNIXSocket.pair
    engine.attach_socket(s1, connection_class: Coax::ConnectionBase)
    assert_equal "welcome", ws_read_json(c1, timeout: 2.0)["type"]

    ident = JSON.generate(channel: FastChannel.name, room: "slow")
    send_masked_json(c1, command: "subscribe", identifier: ident)
    assert_equal "confirm_subscription", ws_read_json(c1, timeout: 2.0)["type"]

    # Blast 30 slow action frames -> exceeds per-connection queue cap (6) and closes with 1008
    frame = ws_client_frame(JSON.generate(command: "message", identifier: ident, data: JSON.generate(action: "slow")))
    30.times { c1.write(frame) rescue break }

    closed_with_1008 = false
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2.0
    while Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
      msg = ws_read_json(c1, timeout: 0.5)
      break if msg.nil?
      if msg["__close__"] == 1008
        closed_with_1008 = true
        break
      end
    end
    evicted = closed_with_1008 ||
              (RbConfig::CONFIG["host_os"] =~ /mswin|mingw|cygwin/ && engine.stats[:active_connections] == 0)
    assert evicted, "Abusive client should be closed with 1008 policy violation"
  ensure
    c1&.close rescue nil
    engine&.stop
  end

  def test_internal_channel_remote_disconnect_and_post_subscribe_hook
    conn_class = Class.new(Coax::ConnectionBase) do
      identified_by :user_id

      def connect
        self.user_id = env["HTTP_X_USER_ID"]
      end
    end

    engine = make_engine(workers: 2, io_threads: 1)
    s1, c1 = UNIXSocket.pair
    engine.attach_socket(s1, connection_class: conn_class, env: { "HTTP_X_USER_ID" => "user_99" })
    assert_equal "welcome", ws_read_json(c1, timeout: 2.0)["type"]

    # Simulate ActionCable.server.remote_connections.where(user_id: "user_99").disconnect(reconnect: false)
    engine.broadcast("action_cable/user_99", JSON.generate(type: "disconnect", reconnect: false))

    disconnect = ws_read_json(c1, timeout: 2.0)
    assert_equal({ "type" => "disconnect", "reason" => "remote", "reconnect" => false }, disconnect)
  ensure
    c1&.close rescue nil
    engine&.stop
  end

  def test_broadcast_on_native_stream_does_not_drop_upstream_subscription_on_unrelated_unsubscribe
    fake_adapter = Class.new do
      attr_reader :subs, :unsubs
      def initialize
        @mutex = Mutex.new
        @subs = {}
        @unsubs = []
      end
      def subscribe(channel, callback, _success = nil)
        @mutex.synchronize { @subs[channel] = callback }
      end
      def unsubscribe(channel, _callback)
        @mutex.synchronize do
          @subs.delete(channel)
          @unsubs << channel
        end
      end
      def broadcast(channel, payload)
        cb = @mutex.synchronize { @subs[channel] }
        cb&.call(payload)
      end
    end.new

    conn_class = Class.new(Coax::ConnectionBase) do
      identified_by :user_id
      def connect
        self.user_id = env["HTTP_X_USER_ID"]
      end
    end

    cfg = Coax::Configuration.new
    cfg.io_threads = 1
    cfg.worker_threads = 2
    cfg.heartbeat_interval_ms = 60_000
    cfg.max_connects_per_sec = 0.0
    cfg.max_subscribes_per_sec = 0.0
    engine = Coax::Engine.new(cfg, pubsub_adapter: fake_adapter).start

    s1, c1 = UNIXSocket.pair
    engine.attach_socket(s1, connection_class: conn_class, env: { "HTTP_X_USER_ID" => "u1" })
    assert_equal "welcome", ws_read_json(c1, timeout: 2.0)["type"]

    # Subscribe to two native hibernated channels on the same connection (which also has a pinned internal channel)
    ident_unreads = JSON.generate(channel: FastChannel.name, room: "unreads")
    ident_room    = JSON.generate(channel: FastChannel.name, room: "room1")
    send_masked_json(c1, command: "subscribe", identifier: ident_unreads)
    assert_equal "confirm_subscription", ws_read_json(c1, timeout: 2.0)["type"]
    send_masked_json(c1, command: "subscribe", identifier: ident_room)
    assert_equal "confirm_subscription", ws_read_json(c1, timeout: 2.0)["type"]

    # Wait briefly for upstream adapter activation
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2.0
    sleep 0.01 until fake_adapter.subs.key?("room:unreads") || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
    assert fake_adapter.subs.key?("room:unreads"), "Expected upstream subscription for room:unreads"

    # First broadcast on native stream (must NOT auto-vivify @pinned_listeners["room:unreads"])
    engine.broadcast("room:unreads", JSON.generate(seq: 1))
    assert_equal({ "seq" => 1 }, ws_read_json(c1, timeout: 2.0)["message"])

    # Unsubscribe from unrelated room channel (e.g. switching rooms in Campfire)
    send_masked_json(c1, command: "unsubscribe", identifier: ident_room)
    sleep 0.1

    refute_includes fake_adapter.unsubs, "room:unreads",
                    "Unrelated unsubscribe must not deactivate upstream subscription for room:unreads"

    # Subsequent broadcasts on room:unreads must still arrive!
    engine.broadcast("room:unreads", JSON.generate(seq: 2))
    assert_equal({ "seq" => 2 }, ws_read_json(c1, timeout: 2.0)["message"])
  ensure
    c1&.close rescue nil
    engine&.stop
  end

  def test_server_initiated_close_still_invokes_connection_disconnect
    disconnected = Thread::Queue.new
    conn_class = Class.new(Coax::ConnectionBase) do
      identified_by :user_id
      define_singleton_method(:q) { disconnected }

      def connect
        self.user_id = env["HTTP_X_USER_ID"]
      end

      def disconnect
        self.class.q.push(user_id)
      end
    end

    engine = make_engine(workers: 2, io_threads: 1)
    s1, c1 = UNIXSocket.pair
    engine.attach_socket(s1, connection_class: conn_class, env: { "HTTP_X_USER_ID" => "user_42" })
    assert_equal "welcome", ws_read_json(c1, timeout: 2.0)["type"]

    # Server-initiated disconnect via internal channel
    engine.broadcast("action_cable/user_42", JSON.generate(type: "disconnect", reconnect: false))
    assert_equal "disconnect", ws_read_json(c1, timeout: 2.0)["type"]

    user_id = Timeout.timeout(2.0) { disconnected.pop }
    assert_equal "user_42", user_id
  ensure
    c1&.close rescue nil
    engine&.stop
  end

  def test_per_connection_fifo_order_for_coalesced_unsubscribe_and_resubscribe
    engine = make_engine(workers: 4, io_threads: 1)
    s1, c1 = UNIXSocket.pair
    engine.attach_socket(s1, connection_class: Coax::ConnectionBase)
    assert_equal "welcome", ws_read_json(c1, timeout: 2.0)["type"]

    ident = JSON.generate(channel: FastChannel.name, room: "fifo")
    send_masked_json(c1, command: "subscribe", identifier: ident)
    assert_equal "confirm_subscription", ws_read_json(c1, timeout: 2.0)["type"]

    unsub_frame = ws_client_frame(JSON.generate(command: "unsubscribe", identifier: ident))
    sub_frame   = ws_client_frame(JSON.generate(command: "subscribe", identifier: ident))

    10.times do |i|
      # Coalesce unsubscribe + subscribe in one write to stress worker ordering
      c1.write(unsub_frame + sub_frame)
      reply = ws_read_json(c1, timeout: 2.0)
      assert_equal "confirm_subscription", reply["type"], "Lost re-subscription on iteration #{i}"
    end

    engine.broadcast("room:fifo", JSON.generate(n: 99))
    assert_equal({ "n" => 99 }, ws_read_json(c1, timeout: 2.0)["message"])
  ensure
    c1&.close rescue nil
    engine&.stop
  end
end
