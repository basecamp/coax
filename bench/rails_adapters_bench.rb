# frozen_string_literal: true

$LOAD_PATH.unshift File.expand_path("../lib", __dir__)

require "socket"
require "json"
require "net/http"
require "fileutils"

# Real Rails 8.1.4 + Puma 8.1.4 benchmark comparing Stock ActionCable (COAX=0) vs Coax (COAX=1)
# across all three real adapters: `async`, `redis`, and `solid_cable`.

N_CLIENTS    = (ENV["CLIENTS"] || 500).to_i
N_BROADCASTS = (ENV["BROADCASTS"] || 20).to_i
APP_PATH     = File.expand_path("../test/dummy/app.rb", __dir__)

def free_port
  TCPServer.open("127.0.0.1", 0) { |s| s.addr[1] }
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

def ws_read_json(sock)
  loop do
    h2 = sock.read(2)
    return nil unless h2 && h2.bytesize == 2
    op = h2.getbyte(0) & 0x0F
    len = h2.getbyte(1) & 0x7F
    len = sock.read(2).unpack1("n") if len == 126
    len = sock.read(8).unpack1("Q>") if len == 127
    payload = len > 0 ? sock.read(len) : +""
    next unless op == 0x1
    msg = JSON.parse(payload)
    next if msg["type"] == "ping"
    return msg
  end
end

def ws_connect_http(port, idx)
  sock = TCPSocket.new("127.0.0.1", port)
  sock.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
  req = "GET /cable?user_id=u#{idx} HTTP/1.1\r\n" \
        "Host: 127.0.0.1:#{port}\r\n" \
        "Upgrade: websocket\r\n" \
        "Connection: Upgrade\r\n" \
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" \
        "Sec-WebSocket-Version: 13\r\n" \
        "Sec-WebSocket-Protocol: actioncable-v1-json\r\n" \
        "Cookie: _app_session=#{'a' * 256}\r\n" \
        "\r\n"
  sock.write(req)
  while (line = sock.gets("\r\n"))
    break if line == "\r\n"
  end
  sock
end

def run_rails_case(adapter:, coax:, redis_url: nil, solid_db: nil)
  port = free_port
  env = {
    "COAX" => coax ? "1" : "0",
    "ADAPTER" => adapter,
    "RACTOR_WORKERS" => "0",
    "MALLOC_ARENA_MAX" => "2"
  }
  env["REDIS_URL"] = redis_url if redis_url
  env["SOLID_CABLE_DB"] = solid_db if solid_db

  pid = spawn(
    env,
    RbConfig.ruby, "-e",
    "require #{APP_PATH.inspect}; require 'puma'; require 'puma/launcher'; " \
    "conf = Puma::Configuration.new { |c| c.app(Dummy::Application); c.bind('tcp://127.0.0.1:#{port}'); c.threads(4, 8); c.quiet }; " \
    "Puma::Launcher.new(conf).run",
    out: IO::NULL, err: IO::NULL
  )

  # Wait for Puma to boot
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 15.0
  loop do
    begin
      res = Net::HTTP.get_response(URI("http://127.0.0.1:#{port}/health"))
      break if res.code == "200"
    rescue StandardError
      raise "Puma (#{adapter}, coax=#{coax}) failed to boot" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      sleep 0.05
    end
  end

  ident = JSON.generate(channel: "ChatChannel", room: "lobby")
  sub_frame = ws_client_frame(JSON.generate(command: "subscribe", identifier: ident))

  # Warm up 1 connection so both Stock ActionCable and Coax initialize their
  # one-time background threads / adapter connections before measuring marginal RSS.
  warm = ws_connect_http(port, -1)
  ws_read_json(warm)
  warm.write(sub_frame)
  ws_read_json(warm)
  warm.close
  sleep 0.1

  before = JSON.parse(Net::HTTP.get(URI("http://127.0.0.1:#{port}/stats")))

  # Connect & subscribe all N_CLIENTS over real HTTP/1.1 WebSocket Upgrade
  clients = N_CLIENTS.times.map do |i|
    s = ws_connect_http(port, i)
    ws_read_json(s) # welcome
    s.write(sub_frame)
    s
  end
  clients.each { |s| ws_read_json(s) } # confirm_subscription

  # Give upstream adapter (redis/solid_cable) a brief moment to settle
  sleep 0.1

  after = JSON.parse(Net::HTTP.get(URI("http://127.0.0.1:#{port}/stats")))

  # Broadcast fan-out via real ActionCable.server.broadcast
  n_bcast = (adapter == "solid_cable") ? [N_BROADCASTS, 10].min : N_BROADCASTS
  http = Net::HTTP.new("127.0.0.1", port)
  http.start

  t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  n_bcast.times do |seq|
    body = JSON.generate(stream: "chat_lobby", payload: { text: "hello ##{seq}", from: "bench" })
    http.post("/broadcast", body, { "Content-Type" => "application/json" })
    clients.each { |s| ws_read_json(s) }
  end
  elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0

  http.finish
  clients.each(&:close)

  rss_delta = [after["rss_kb"] - before["rss_kb"], 1].max
  obj_delta = [after["heap_live_slots"] - before["heap_live_slots"], 0].max

  {
    adapter: adapter,
    coax: coax,
    kb_per_conn: rss_delta.to_f / N_CLIENTS,
    total_mb: rss_delta / 1024.0,
    objs_per_conn: obj_delta.to_f / N_CLIENTS,
    bcast_ms: (elapsed * 1000.0) / n_bcast,
    msg_per_sec: (n_bcast * N_CLIENTS) / elapsed
  }
ensure
  if pid
    Process.kill("KILL", pid) rescue nil
    Process.waitpid(pid) rescue nil
  end
end

# Start ephemeral local redis-server for the Redis adapter benchmark
redis_port = free_port
redis_pid = spawn(
  "redis-server", "--port", redis_port.to_s, "--save", "", "--appendonly", "no", "--loglevel", "warning",
  out: IO::NULL, err: IO::NULL
)
sleep 0.2

solid_db_stock = "/tmp/coax_bench_solid_stock_#{Process.pid}.sqlite3"
solid_db_coax  = "/tmp/coax_bench_solid_coax_#{Process.pid}.sqlite3"

begin
  puts "=== Real Rails 8.1 + Puma 8.1 Benchmark: Stock ActionCable vs. Coax (#{N_CLIENTS} concurrent clients) ==="
  puts ""
  puts "| Adapter | Mode | RSS / conn | Total RSS (#{N_CLIENTS} conns) | GC objs / conn | Broadcast latency | Throughput |"
  puts "|---|---|---:|---:|---:|---:|---:|"

  %w[async redis solid_cable].each do |adapter|
    redis_url = (adapter == "redis") ? "redis://127.0.0.1:#{redis_port}/0" : nil

    stock = run_rails_case(adapter: adapter, coax: false, redis_url: redis_url, solid_db: solid_db_stock)
    coax  = run_rails_case(adapter: adapter, coax: true,  redis_url: redis_url, solid_db: solid_db_coax)

    mem_x = stock[:kb_per_conn] / coax[:kb_per_conn]
    obj_x = stock[:objs_per_conn] / [coax[:objs_per_conn], 1.0].max
    lat_x = stock[:bcast_ms] / coax[:bcast_ms]

    puts format("| `%s` | Stock ActionCable | %.1f KB | %.1f MB | %.0f | %.2f ms | %d msg/s |",
                adapter, stock[:kb_per_conn], stock[:total_mb], stock[:objs_per_conn], stock[:bcast_ms], stock[:msg_per_sec].round)
    puts format("| `%s` | **Coax** | **%.1f KB** (%.1fx) | **%.1f MB** | **%.0f** (%.1fx) | **%.2f ms** (%.1fx) | **%d msg/s** |",
                adapter, coax[:kb_per_conn], mem_x, coax[:total_mb], coax[:objs_per_conn], obj_x,
                coax[:bcast_ms], lat_x, coax[:msg_per_sec].round)
  end
ensure
  if redis_pid
    Process.kill("TERM", redis_pid) rescue nil
    Process.waitpid(redis_pid) rescue nil
  end
  FileUtils.rm_f([solid_db_stock, "#{solid_db_stock}-wal", "#{solid_db_stock}-shm",
                  solid_db_coax, "#{solid_db_coax}-wal", "#{solid_db_coax}-shm"])
end
