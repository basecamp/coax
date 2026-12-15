# frozen_string_literal: true

require "socket"
require "json"
require "net/http"
require "fileutils"
require "open3"
require "tmpdir"
require "securerandom"
require "base64"

# Runs the 4 README benchmark tables:
#   1. 1,000 clients, 1 CPU core, 1 GB RAM (Synthetic Rails + ONCE Campfire)
#   2. 1,000 clients, 4 CPU cores, 2 GB RAM (Synthetic Rails + ONCE Campfire)
# Modes: Stock ActionCable, Coax, Coax (Ractor)
# Metrics: steady VmRSS, peak VmHWM, Fan-Out latency (p50/p90/p99), Delivery latency (p50/p90/p99)

COAX_ROOT        = File.expand_path("..", __dir__)
COAX_LIB         = File.join(COAX_ROOT, "lib")
CAMPFIRE_DIR     = ENV.fetch("CAMPFIRE_DIR", "/home/stanko/Work/basecamp/once-campfire")
VERIFICATION_DIR = ENV.fetch("VERIFICATION_DIR", "/home/stanko/Work/basecamp/once-campfire-verification")
LOADGEN          = File.join(VERIFICATION_DIR, "loadgen/target/release/loadgen")
SEED_DIR         = File.join(VERIFICATION_DIR, "fixtures/default")

CLIENTS     = (ENV["CLIENTS"] || 1000).to_i
BROADCASTS  = (ENV["BROADCASTS"] || 20).to_i
CLIENT_CPUS = ENV.fetch("CLIENT_CPUS", "12-15")

$stdout.sync = true

def free_port
  TCPServer.open("127.0.0.1", 0) { |s| s.addr[1] }
end

def read_proc_mem_mb(pid)
  status = File.read("/proc/#{pid}/status")
  rss = status[/VmRSS:\s+(\d+)\s+kB/, 1].to_i / 1024.0
  hwm = status[/VmHWM:\s+(\d+)\s+kB/, 1].to_i / 1024.0
  [rss, hwm]
rescue StandardError
  [0.0, 0.0]
end

def percentile(sorted, pct)
  return 0.0 if sorted.empty?
  idx = ((pct / 100.0) * (sorted.length - 1)).round
  sorted[idx]
end

def ws_client_frame(payload)
  bytes = payload.b
  len = bytes.bytesize
  hdr = if len < 126
          [0x81, 0x80 | len].pack("CC")
        elsif len <= 65_535
          [0x81, 0x80 | 126, len].pack("CCn")
        else
          [0x81, 0x80 | 127, len].pack("CCQ>")
        end
  mask = "\x11\x22\x33\x44".b
  mb = mask.bytes
  masked = bytes.bytes.each_with_index.map { |b, i| b ^ mb[i & 3] }.pack("C*")
  hdr + mask + masked
end

def ws_handshake(port)
  sock = TCPSocket.new("127.0.0.1", port)
  sock.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
  key = Base64.strict_encode64(Random.bytes(16))
  sock.write(
    "GET /cable HTTP/1.1\r\n" \
    "Host: 127.0.0.1:#{port}\r\n" \
    "Origin: http://127.0.0.1:#{port}\r\n" \
    "Upgrade: websocket\r\n" \
    "Connection: Upgrade\r\n" \
    "Sec-WebSocket-Key: #{key}\r\n" \
    "Sec-WebSocket-Version: 13\r\n" \
    "Sec-WebSocket-Protocol: actioncable-v1-json\r\n\r\n"
  )
  hdr = +""
  hdr << sock.readpartial(1024) until hdr.include?("\r\n\r\n")
  raise "Handshake failed" unless hdr.start_with?("HTTP/1.1 101")
  leftover = hdr.split("\r\n\r\n", 2)[1] || +""
  [sock, leftover.b]
end

def extract_frames(buf)
  frames = []
  loop do
    break if buf.bytesize < 2
    b0, b1 = buf.unpack("CC")
    len = b1 & 0x7F
    off = 2
    if len == 126
      break if buf.bytesize < 4
      len = buf.byteslice(2, 2).unpack1("n")
      off = 4
    elsif len == 127
      break if buf.bytesize < 10
      len = buf.byteslice(2, 8).unpack1("Q>")
      off = 10
    end
    break if buf.bytesize < off + len
    op = b0 & 0x0F
    payload = buf.byteslice(off, len)
    buf.slice!(0, off + len)
    frames << [op, payload]
  end
  frames
end

def run_synthetic_case(cores:, server_cpus:, mem_gb:, mode:)
  port = free_port
  tmpdir = Dir.mktmpdir("coax-synth-")
  server_script = File.join(tmpdir, "server.rb")
  File.write(server_script, <<~RUBY)
    $LOAD_PATH.unshift(#{COAX_LIB.inspect})
    require "action_controller/railtie"
    require "action_cable/engine"
    require "puma"
    require "puma/server"

    class SynthApp < Rails::Application
      config.root = #{tmpdir.inspect}
      config.eager_load = false
      config.secret_key_base = "bench-secret-key-base-0123456789abcdef"
      config.logger = Logger.new(IO::NULL)
      config.log_level = :error
      config.action_cable.disable_request_forgery_protection = true
      config.action_cable.cable = { "adapter" => "async" }
      config.action_cable.worker_pool_size = 4
      routes.append do
        mount ActionCable.server => "/cable"
        get "/up" => proc { [200, {}, ["ok"]] }
        post "/broadcast" => proc { |env|
          seq = env["QUERY_STRING"][/seq=(\\d+)/, 1].to_i
          ActionCable.server.broadcast("synth_room", { seq: seq, body: "hello from benchmark \#{seq}" })
          [200, {}, ["ok"]]
        }
      end
    end

    module ApplicationCable
      class Connection < ActionCable::Connection::Base
        identified_by :uid
        def connect
          self.uid = "u"
        end
      end

      class Channel < ActionCable::Channel::Base
      end
    end

    class BenchChannel < ApplicationCable::Channel
      def subscribed
        stream_from "synth_room"
      end
    end

    SynthApp.initialize!

    mode = #{mode.inspect}
    if mode != "stock"
      require "coax"
      Coax.install!
      Coax.configuration.auto_configure!(
        cable_config: ActionCable.server.config,
        cpu_count: #{cores},
        memory_bytes: #{mem_gb} * 1024 * 1024 * 1024,
        ractorize: (mode == "ractor")
      )
      Coax.configuration.max_connects_per_sec = 0.0
      Coax.configuration.max_subscribes_per_sec = 0.0
      BenchChannel.ractor_safe! if mode == "ractor"
    end

    server = Puma::Server.new(SynthApp, nil, min_threads: 4, max_threads: 5)
    server.add_tcp_listener("127.0.0.1", #{port})
    server.run.join
  RUBY

  log_path = File.join(tmpdir, "server.log")
  pid = spawn(
    { "MALLOC_ARENA_MAX" => "2" },
    "taskset", "-c", server_cpus,
    RbConfig.ruby, server_script,
    out: log_path, err: log_path
  )

  base = "http://127.0.0.1:#{port}"
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 20.0
  loop do
    begin
      res = Net::HTTP.get_response(URI("#{base}/up"))
      break if res.code == "200"
    rescue StandardError
      raise "Synth server failed to boot:\n#{File.read(log_path)}" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      sleep 0.05
    end
  end

  ident = JSON.generate(channel: "BenchChannel")
  sub_frame = ws_client_frame(JSON.generate(command: "subscribe", identifier: ident))

  socks = []
  bufs = {}
  confirmed = {}

  # Connect in batches
  CLIENTS.times do
    s, rem = ws_handshake(port)
    s.write(sub_frame)
    socks << s
    bufs[s] = rem
    confirmed[s] = false
  end

  # Wait for all confirm_subscription frames
  sub_deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 20.0
  remaining = socks.dup
  until remaining.empty?
    raise "Timed out waiting for subscriptions (#{remaining.size} left)" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > sub_deadline
    ready = IO.select(remaining, nil, nil, 0.2)
    next unless ready
    ready[0].each do |s|
      begin
        bufs[s] << s.read_nonblock(8192)
      rescue IO::WaitReadable
        next
      end
      extract_frames(bufs[s]).each do |op, payload|
        next unless op == 0x1
        if payload.include?("confirm_subscription")
          confirmed[s] = true
          remaining.delete(s)
        end
      end
    end
  end

  sleep 0.2
  steady_rss, _ = read_proc_mem_mb(pid)

  fanout_ms = []
  delivery_ms = []

  http = Net::HTTP.new("127.0.0.1", port)
  http.start

  BROADCASTS.times do |seq|
    marker = "\"seq\":#{seq}"
    pending = {}
    socks.each { |s| pending[s] = true }

    t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    http.post("/broadcast?seq=#{seq}", "")

    b_deadline = t0 + 15.0
    until pending.empty?
      raise "Broadcast #{seq} timed out (#{pending.size} left)" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > b_deadline
      ready = IO.select(pending.keys, nil, nil, 0.1)
      next unless ready
      now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      dt = (now - t0) * 1000.0
      ready[0].each do |s|
        begin
          bufs[s] << s.read_nonblock(16384)
        rescue IO::WaitReadable
          next
        end
        extract_frames(bufs[s]).each do |op, payload|
          next unless op == 0x1
          if payload.include?(marker)
            pending.delete(s)
            delivery_ms << dt
          end
        end
      end
    end
    fanout_ms << ((Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0) * 1000.0)
  end

  http.finish rescue nil
  _, peak_rss = read_proc_mem_mb(pid)

  fanout_ms.sort!
  delivery_ms.sort!

  {
    rss_mb: steady_rss,
    peak_mb: peak_rss,
    f_p50: percentile(fanout_ms, 50),
    f_p90: percentile(fanout_ms, 90),
    f_p99: percentile(fanout_ms, 99),
    d_p50: percentile(delivery_ms, 50),
    d_p90: percentile(delivery_ms, 90),
    d_p99: percentile(delivery_ms, 99)
  }
ensure
  socks&.each { |s| s.close rescue nil }
  if pid
    Process.kill("KILL", pid) rescue nil
    Process.waitpid(pid) rescue nil
  end
  FileUtils.rm_rf(tmpdir) if tmpdir
end

def run_loadgen(*args)
  out, err, status = Open3.capture3("taskset", "-c", CLIENT_CPUS, LOADGEN, *args)
  raise "loadgen #{args.first} failed (#{status.exitstatus}): #{err}" unless status.success?
  JSON.parse(out)
end

def run_campfire_case(cores:, server_cpus:, mem_gb:, mode:, redis_url:, ref_env:, labels:)
  port = free_port
  tmpdir = Dir.mktmpdir("coax-cf-readme-")
  db_copy = File.join(tmpdir, "production.sqlite3")
  FileUtils.cp(File.join(SEED_DIR, "db/production.sqlite3"), db_copy)

  stream_file = File.join(tmpdir, "room_stream.txt")
  room_id = labels.fetch("rooms.watercooler").to_s

  ru_path = File.join(tmpdir, "config.ru")
  File.write(ru_path, <<~RUBY)
    require_relative #{File.join(CAMPFIRE_DIR, "config/environment").inspect}
    ActiveJob::Base.queue_adapter = :async
    room = Room.find(#{room_id.to_i})
    File.write(#{stream_file.inspect}, "RoomMessagesChannel|" + RoomMessagesChannel.signed_stream_name([room, :messages]))
    mode = #{mode.inspect}
    if mode != "stock"
      $LOAD_PATH.unshift(#{COAX_LIB.inspect})
      require "coax"
      Coax.install!
      Coax.configuration.auto_configure!(
        cable_config: ActionCable.server.config,
        cpu_count: #{cores},
        memory_bytes: #{mem_gb} * 1024 * 1024 * 1024,
        ractorize: (mode == "ractor")
      )
      Coax.configuration.max_connects_per_sec = 0.0
      Coax.configuration.max_subscribes_per_sec = 0.0
    end
    run Rails.application
  RUBY

  env = ref_env.merge(
    "REDIS_URL" => redis_url,
    "DATABASE_URL" => "sqlite3:#{db_copy}",
    "RAILS_LOG_LEVEL" => "error",
    "WEB_CONCURRENCY" => "0",
    "RAILS_MAX_THREADS" => "5",
    "MALLOC_ARENA_MAX" => "2"
  )

  log_path = File.join(tmpdir, "puma.log")
  pid = spawn(
    env,
    "taskset", "-c", server_cpus,
    "bundle", "exec", "puma",
    "-b", "tcp://127.0.0.1:#{port}",
    "-t", "4:5",
    "-e", "production",
    ru_path,
    chdir: CAMPFIRE_DIR,
    out: log_path, err: log_path
  )

  base = "http://127.0.0.1:#{port}"
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 25.0
  loop do
    begin
      res = Net::HTTP.get_response(URI("#{base}/up"))
      break if res.code == "200"
    rescue StandardError
      raise "Puma failed to boot:\n#{File.read(log_path)}" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      sleep 0.1
    end
  end

  email = labels.fetch("emails.david")
  password = ref_env.fetch("VERIFICATION_PASSWORD")
  login = run_loadgen("login", "--base", base, "--email", email, "--password", password)
  cookie = login.fetch("cookie")
  scrape = run_loadgen("scrape", "--base", base, "--room", room_id, "--cookie", cookie)
  room_stream = File.read(stream_file).strip
  streams = (scrape.fetch("streams") + [room_stream]).uniq.join(",")

  cable_res = run_loadgen(
    "cable",
    "--base", base,
    "--room", room_id,
    "--cookie", cookie,
    "--streams", streams,
    "--clients", CLIENTS.to_s,
    "--latency-msgs", BROADCASTS.to_s,
    "--interval-ms", "150",
    "--tput-secs", "4",
    "--posters", "4"
  )

  steady_rss, peak_rss = read_proc_mem_mb(pid)
  lat = cable_res.fetch("latency")
  ac = lat["all_clients"] || {}
  pd = lat["per_client"] || {}

  {
    rss_mb: steady_rss,
    peak_mb: peak_rss,
    f_p50: ac["p50_ms"].to_f,
    f_p90: ac["p90_ms"].to_f,
    f_p99: ac["p99_ms"].to_f,
    d_p50: pd["p50_ms"].to_f,
    d_p90: pd["p90_ms"].to_f,
    d_p99: pd["p99_ms"].to_f,
    lat_keys: lat.keys
  }
ensure
  if pid
    Process.kill("KILL", pid) rescue nil
    Process.waitpid(pid) rescue nil
  end
  FileUtils.rm_rf(tmpdir) if tmpdir
end

def fmt_row(label, r)
  format("| %-17s | %.1f MB | %.1f MB | %.1f ms | %.1f ms | %.1f ms | %.1f ms | %.1f ms | %.1f ms |",
         label, r[:rss_mb], r[:peak_mb], r[:f_p50], r[:f_p90], r[:f_p99], r[:d_p50], r[:d_p90], r[:d_p99])
end

ref_env = File.readlines(File.join(SEED_DIR, "reference.env"), chomp: true)
              .reject { |l| l.empty? || l.start_with?("#") }
              .to_h { |l| l.split("=", 2) }
labels = JSON.parse(File.read(File.join(SEED_DIR, "labels.json")))

redis_port = free_port
redis_pid = spawn("redis-server", "--port", redis_port.to_s, "--save", "", "--appendonly", "no", "--loglevel", "warning",
                  out: IO::NULL, err: IO::NULL)
sleep 0.2
redis_url = "redis://127.0.0.1:#{redis_port}/0"

profiles = [
  { title: "1,000 clients, 1 CPU core, 1GB RAM", cores: 1, cpus: "8", mem_gb: 1 },
  { title: "1,000 clients, 4 CPU cores, 2GB RAM", cores: 4, cpus: "8-11", mem_gb: 2 }
]

modes = [
  ["Stock ActionCable", "stock"],
  ["Coax", "coax"],
  ["Coax (Ractor)", "ractor"]
]

begin
  profiles.each do |prof|
    puts "### #{prof[:title]}"
    puts ""
    unless ENV["SKIP_SYNTH"] == "1"
      puts "In a synthetic test"
      puts ""
      puts "|                   | Memory (RSS) | Peak Memory (RSS) | Fan-Out latency p50 | p90 | p99 | Delivery latency p50 | p90 | p99 |"
      puts "|:------------------|-------------:|------------------:|--------------------:|----:|----:|---------------------:|----:|----:|"
      modes.each do |label, mode|
        r = run_synthetic_case(cores: prof[:cores], server_cpus: prof[:cpus], mem_gb: prof[:mem_gb], mode: mode)
        puts fmt_row(label, r)
      end
      puts ""
    end
    puts "In Campfire (commit 6ce17df)"
    puts ""
    puts "|                   | Memory (RSS) | Peak Memory (RSS) | Fan-Out latency p50 | p90 | p99 | Delivery latency p50 | p90 | p99 |"
    puts "|:------------------|-------------:|------------------:|--------------------:|----:|----:|---------------------:|----:|----:|"
    modes.each do |label, mode|
      r = run_campfire_case(cores: prof[:cores], server_cpus: prof[:cpus], mem_gb: prof[:mem_gb], mode: mode,
                            redis_url: redis_url, ref_env: ref_env, labels: labels)
      puts fmt_row(label, r)
    end
    puts ""
  end
ensure
  Process.kill("TERM", redis_pid) rescue nil
  Process.waitpid(redis_pid) rescue nil
end
