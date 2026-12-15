# frozen_string_literal: true

$LOAD_PATH.unshift File.expand_path("../lib", __dir__)

require "socket"
require "json"
require "coax"

# Fair, apples-to-apples benchmark comparing:
#   1. Plain Ruby ActionCable-style server (per-conn Connection + Rack env + Channel +
#      WS framing + SubscriberMap Procs + per-subscriber JSON/frame build in Ruby)
#   2. Coax (native C11 reactor + Tier 1 env stripping + Tier 2 channel hibernation +
#      interned identifiers + single-frame zero-copy broadcast fan-out)
#
# Server and client driver run in separate processes so server VmRSS reflects
# ONLY server-side memory per connected client.

N_CLIENTS = (ENV["CLIENTS"] || 500).to_i
N_BROADCASTS = (ENV["BROADCASTS"] || 40).to_i

def current_rss_kb
  if File.readable?("/proc/self/status")
    File.read("/proc/self/status")[/VmRSS:\s+(\d+)\s+kB/, 1].to_i
  else
    `ps -o rss= -p #{Process.pid}`.to_i
  end
end

def realistic_rack_env(idx)
  {
    "REQUEST_METHOD" => "GET",
    "PATH_INFO" => "/cable",
    "QUERY_STRING" => "",
    "SERVER_NAME" => "localhost",
    "SERVER_PORT" => "3000",
    "REMOTE_ADDR" => "127.0.0.1",
    "HTTP_HOST" => "localhost:3000",
    "HTTP_ORIGIN" => "http://localhost:3000",
    "HTTP_USER_AGENT" => "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
    "HTTP_ACCEPT_LANGUAGE" => "en-US,en;q=0.9",
    "HTTP_UPGRADE" => "websocket",
    "HTTP_CONNECTION" => "Upgrade",
    "HTTP_SEC_WEBSOCKET_KEY" => "dGhlIHNhbXBsZSBub25jZQ==",
    "HTTP_SEC_WEBSOCKET_PROTOCOL" => "actioncable-v1-json",
    "HTTP_COOKIE" => "_app_session=#{('a'.ord + (idx % 26)).chr * 512}; user_prefs=theme%3Ddark%26tz%3DUTC",
    "HTTP_X_USER_ID" => "user_#{idx}"
  }
end

def ws_client_frame(payload)
  bytes = payload.b
  len = bytes.bytesize
  hdr = len < 126 ? [0x81, 0x80 | len].pack("CC") : [0x81, 0x80 | 126, len].pack("CCn")
  mask = "\x37\xFA\x21\x3D".b
  mb = mask.bytes
  masked = bytes.bytes.each_with_index.map { |b, i| b ^ mb[i & 3] }.pack("C*")
  hdr + mask + masked
end

def ws_server_frame(payload)
  bytes = payload.b
  len = bytes.bytesize
  hdr = if len < 126
          [0x81, len].pack("CC")
        elsif len <= 65_535
          [0x81, 126, len].pack("CCn")
        else
          [0x81, 127, len].pack("CCQ>")
        end
  hdr + bytes
end

def ws_read_frame(sock)
  h2 = sock.read(2)
  return nil unless h2 && h2.bytesize == 2
  b1 = h2.getbyte(1)
  len = b1 & 0x7F
  if len == 126
    len = sock.read(2).unpack1("n")
  elsif len == 127
    len = sock.read(8).unpack1("Q>")
  end
  len > 0 ? sock.read(len) : +""
end

# ---- Plain Ruby ActionCable-style Server ----
class PlainRubyServer
  PlainConn = Struct.new(:sock, :env, :user_id, :read_buf, :write_queue, :channels)
  PlainChannel = Struct.new(:conn, :identifier, :params, :streams)

  def initialize
    @conns = []
    @subscribers = Hash.new { |h, k| h[k] = [] }
  end

  def accept_client(sock, idx)
    env = realistic_rack_env(idx)
    conn = PlainConn.new(sock, env, env["HTTP_X_USER_ID"], String.new(capacity: 4096), [], {})
    @conns << conn
    sock.write(ws_server_frame('{"type":"welcome"}'))

    # Read masked subscribe frame in pure Ruby
    h2 = sock.read(2)
    len = h2.getbyte(1) & 0x7F
    len = sock.read(2).unpack1("n") if len == 126
    mask = sock.read(4).bytes
    raw = sock.read(len).bytes.each_with_index.map { |b, i| b ^ mask[i & 3] }.pack("C*")
    msg = JSON.parse(raw)
    ident = msg["identifier"]
    params = JSON.parse(ident)

    ch = PlainChannel.new(conn, ident, params, ["bench_room"])
    conn.channels[ident] = ch
    cb = ->(payload_json) {
      decoded = JSON.parse(payload_json)
      envelope = JSON.generate(identifier: ident, message: decoded)
      sock.write(ws_server_frame(envelope))
    }
    @subscribers["bench_room"] << cb
    sock.write(ws_server_frame(JSON.generate(identifier: ident, type: "confirm_subscription")))
  end

  def broadcast(stream, payload_json)
    @subscribers[stream].each { |cb| cb.call(payload_json) }
  end

  def close_all
    @conns.each { |c| c.sock.close rescue nil }
    @conns.clear
    @subscribers.clear
  end
end

# ---- Coax Connection & Channel ----
class BenchCoaxConn < Coax::ConnectionBase
  identified_by :user_id
  def connect
    self.user_id = env["HTTP_X_USER_ID"]
  end
end

class BenchCoaxChannel < Coax::ChannelBase
  def subscribed
    stream_from "bench_room"
  end
end

def run_benchmark(mode)
  server_sock = TCPServer.new("127.0.0.1", 0)
  server_sock.listen(4096)
  port = server_sock.addr[1]
  ctrl_r, ctrl_w = IO.pipe
  res_r, res_w = IO.pipe

  pid = fork do
    ctrl_r.close
    res_w.close

    # Client driver process: connects N_CLIENTS sockets and subscribes each one
    ident = JSON.generate(channel: "BenchCoaxChannel")
    sub_frame = ws_client_frame(JSON.generate(command: "subscribe", identifier: ident))

    clients = N_CLIENTS.times.map do
      s = TCPSocket.new("127.0.0.1", port)
      s.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
      s
    end

    clients.each do |c|
      ws_read_frame(c) # welcome
      c.write(sub_frame)
    end
    clients.each do |c|
      ws_read_frame(c) # confirm_subscription
    end

    # Signal server: all clients subscribed & idle, take memory measurement
    ctrl_w.puts("SUBSCRIBED")
    ctrl_w.flush

    # Wait for server to begin broadcasts
    res_r.gets

    N_BROADCASTS.times do
      clients.each { |c| ws_read_frame(c) }
    end

    ctrl_w.puts("BROADCASTS_DONE")
    ctrl_w.flush

    # Wait for server to finish before closing sockets
    res_r.gets
    clients.each(&:close)
    exit!(0)
  end

  ctrl_w.close
  res_r.close

  if mode == :plain_ruby
    srv = PlainRubyServer.new
    GC.start(full_mark: true, immediate_sweep: true)
    rss_before = current_rss_kb
    objs_before = GC.stat(:heap_live_slots)

    t_conn0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    accepted = N_CLIENTS.times.map do
      s = server_sock.accept
      s.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
      s
    end
    accepted.each_with_index { |s, i| srv.accept_client(s, i) }
    ctrl_r.gets # SUBSCRIBED
    t_conn = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t_conn0

    GC.start(full_mark: true, immediate_sweep: true)
    rss_after = current_rss_kb
    objs_after = GC.stat(:heap_live_slots)

    payload = JSON.generate(body: "hello from benchmark!", seq: 1)
    res_w.puts("GO")
    res_w.flush

    t_b0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    N_BROADCASTS.times { srv.broadcast("bench_room", payload) }
    ctrl_r.gets # BROADCASTS_DONE
    t_bcast = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t_b0

    res_w.puts("DONE")
    res_w.flush
    srv.close_all
  else
    cfg = Coax::Configuration.new
    cfg.io_threads = (ENV["IO_THREADS"] || 4).to_i
    cfg.heartbeat_interval_ms = 60_000
    cfg.worker_threads = 4
    cfg.max_pending_handshakes = [N_CLIENTS * 2, 10_000].max
    eng = Coax::Engine.new(cfg)
    eng.start

    GC.start(full_mark: true, immediate_sweep: true)
    rss_before = current_rss_kb
    objs_before = GC.stat(:heap_live_slots)

    t_conn0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    N_CLIENTS.times do |i|
      s = server_sock.accept
      eng.attach_socket(s, connection_class: BenchCoaxConn, env: realistic_rack_env(i))
    end
    ctrl_r.gets # SUBSCRIBED
    t_conn = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t_conn0

    GC.start(full_mark: true, immediate_sweep: true)
    sleep 0.05
    rss_after = current_rss_kb
    objs_after = GC.stat(:heap_live_slots)

    payload = JSON.generate(body: "hello from benchmark!", seq: 1)
    res_w.puts("GO")
    res_w.flush

    t_b0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    N_BROADCASTS.times { eng.broadcast_raw("bench_room", payload) }
    ctrl_r.gets # BROADCASTS_DONE
    t_bcast = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t_b0

    res_w.puts("DONE")
    res_w.flush
    eng.stop
  end

  Process.waitpid(pid)
  server_sock.close
  ctrl_r.close
  res_w.close

  {
    mode: mode,
    rss_kb: [rss_after - rss_before, 1].max,
    kb_per_conn: [rss_after - rss_before, 1].max.to_f / N_CLIENTS,
    live_objs: [objs_after - objs_before, 0].max,
    objs_per_conn: [objs_after - objs_before, 0].max.to_f / N_CLIENTS,
    connect_ms: t_conn * 1000.0,
    conns_per_sec: N_CLIENTS / t_conn,
    bcast_total_ms: t_bcast * 1000.0,
    bcast_ms_each: (t_bcast * 1000.0) / N_BROADCASTS,
    deliveries_per_sec: (N_BROADCASTS * N_CLIENTS) / t_bcast
  }
end

# Run each server benchmark in its own clean forked process so heap pages don't overlap
def run_isolated(mode)
  r, w = IO.pipe
  pid = fork do
    r.close
    result = run_benchmark(mode)
    w.write(JSON.generate(result))
    w.close
    exit!(0)
  end
  w.close
  raw = r.read
  r.close
  Process.waitpid(pid)
  JSON.parse(raw, symbolize_names: true)
end

plain = run_isolated(:plain_ruby)
coax  = run_isolated(:coax)

mem_ratio = plain[:kb_per_conn] / coax[:kb_per_conn]
obj_ratio = plain[:objs_per_conn] / [coax[:objs_per_conn], 0.1].max
tp_ratio  = coax[:deliveries_per_sec] / plain[:deliveries_per_sec]
lat_ratio = plain[:bcast_ms_each] / coax[:bcast_ms_each]

puts "=== Plain Ruby vs Coax (#{N_CLIENTS} concurrent TCP clients, #{N_BROADCASTS} broadcasts = #{N_CLIENTS * N_BROADCASTS} deliveries) ==="
puts ""
puts "| Metric | Plain Ruby | Coax | Improvement |"
puts "|---|---:|---:|---:|"
puts format("| Server RSS / connection | %.2f KB | %.2f KB | **%.1fx less RAM** |",
            plain[:kb_per_conn], coax[:kb_per_conn], mem_ratio)
puts format("| Total server RSS (%d conns) | %.2f MB | %.2f MB | **%.1fx smaller** |",
            N_CLIENTS, plain[:rss_kb] / 1024.0, coax[:rss_kb] / 1024.0, mem_ratio)
puts format("| Live Ruby GC objects / conn | %.0f objs | %.0f objs | **%.1fx fewer GC objs** |",
            plain[:objs_per_conn], coax[:objs_per_conn], obj_ratio)
puts format("| Broadcast latency (%d clients) | %.2f ms | %.2f ms | **%.1fx faster** |",
            N_CLIENTS, plain[:bcast_ms_each], coax[:bcast_ms_each], lat_ratio)
puts format("| Broadcast throughput | %d msg/s | %d msg/s | **%.1fx higher** |",
            plain[:deliveries_per_sec].round, coax[:deliveries_per_sec].round, tp_ratio)
