# frozen_string_literal: true

$LOAD_PATH.unshift File.expand_path("../lib", __dir__)

require "socket"
require "json"
require "coax"
require_relative "../test/test_helper"

include WsTestHelper

class BenchConnection < Coax::ConnectionBase
  identified_by :user_id

  def connect
    self.user_id = env["HTTP_X_USER_ID"]
  end
end

class BenchRoomChannel < Coax::ChannelBase
  def subscribed
    stream_from "bench_room"
  end
end

def current_rss_kb
  if File.readable?("/proc/self/status")
    File.read("/proc/self/status")[/VmRSS:\s+(\d+)\s+kB/, 1].to_i
  else
    `ps -o rss= -p #{Process.pid}`.to_i
  end
end

n_clients = (ENV["CLIENTS"] || 400).to_i
cfg = Coax::Configuration.new
cfg.heartbeat_interval_ms = 60_000
cfg.worker_threads = 4
engine = Coax::Engine.new(cfg)
engine.start

GC.start(full_mark: true, immediate_sweep: true)
rss_before = current_rss_kb

ident = JSON.generate(channel: "BenchRoomChannel")
sub_frame = ws_client_frame(JSON.generate(command: "subscribe", identifier: ident))
clients = []

t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
n_clients.times do |i|
  s_srv, s_cli = UNIXSocket.pair
  engine.attach_socket(
    s_srv,
    connection_class: BenchConnection,
    env: {
      "HTTP_X_USER_ID" => "user_#{i}",
      "HTTP_COOKIE" => "session=" + ("a" * 2048),
      "PATH_INFO" => "/cable"
    }
  )
  clients << s_cli
end

clients.each do |cli|
  ws_read_json(cli, timeout: 5.0) # welcome
  cli.write(sub_frame)
end
clients.each do |cli|
  ws_read_json(cli, timeout: 5.0) # confirm_subscription
end
t_connect = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0

# Run GC to measure steady-state idle RSS with hibernated channels & stripped env
GC.start(full_mark: true, immediate_sweep: true)
sleep 0.06
rss_after = current_rss_kb
st = engine.stats

# Measure broadcast fan-out latency across all N clients (20 broadcasts)
n_bcast = 20
payload = JSON.generate(text: "hello from coax!", ts: Time.now.to_i)
t_b0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
n_bcast.times do
  engine.broadcast_raw("bench_room", payload)
  clients.each { |cli| ws_read_frame(cli, timeout: 5.0) }
end
t_bcast = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t_b0

rss_delta_kb = [rss_after - rss_before, 0].max
kb_per_conn = rss_delta_kb.to_f / n_clients
native_b_per_conn = st[:native_pool_bytes].to_f / n_clients

puts "=== Coax Benchmark (#{n_clients} concurrent clients, 1 shared room) ==="
puts format("Connect + subscribe %d clients: %.2f ms (%.0f conns/sec)", n_clients, t_connect * 1000, n_clients / t_connect)
puts format("Steady-state RSS delta: %d KB total -> %.2f KB / connection (includes client test sockets!)", rss_delta_kb, kb_per_conn)
puts format("Native C pool memory: %d bytes total (%.0f bytes / connection)", st[:native_pool_bytes], native_b_per_conn)
puts format("Hibernated channels: %d | Pinned channels: %d | Interned idents: %d",
            st[:hibernated_channels], st[:pinned_channels], st[:interned_identifiers])
puts format("Broadcast fan-out (%d broadcasts x %d clients = %d deliveries): %.2f ms (%.2f ms/broadcast, %.0f deliveries/sec)",
            n_bcast, n_clients, n_bcast * n_clients, t_bcast * 1000, (t_bcast * 1000) / n_bcast,
            (n_bcast * n_clients) / t_bcast)

clients.each(&:close)
engine.stop
