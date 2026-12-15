#!/usr/bin/env ruby
# frozen_string_literal: true

require "optparse"
require "etc"
require "socket"
require "json"
require "net/http"
require "fileutils"
require "tmpdir"
require "base64"

# Apples-to-apples benchmark: AnyCable (anycable-go + Puma + Redis) vs Coax (Puma + Coax + Redis).
# Both run on the exact same Rails 8.1 app, same Redis server, same CPU core(s), same 1,000 clients
# x 6 channels, with warmup before sampling. Memory reports total RSS across all app processes
# (Puma + anycable-go for AnyCable; single Puma process for Coax).

COAX_ROOT = File.expand_path("../..", __dir__)
COAX_LIB  = File.join(COAX_ROOT, "lib")

options = {
  cpu: Etc.nprocessors,
  mem: "2G",
  clients: 1000,
  channels: 6,
  subscriptions: 1,
  broadcasts: 50,
  warmup_broadcasts: 5,
  cpu_waves: 25,
  cpu_warmup_waves: 3,
  cpu_batch: 40,
  cpu_rounds: 250,
  anycable_bin: ENV.fetch("ANYCABLE_GO_BIN", File.expand_path("~/.local/bin/anycable-go"))
}

OptionParser.new do |opts|
  opts.banner = "Usage: bin/benchmark anycable [options]"
  opts.on("--cpu N", Integer, "Simulated CPU core count (default: #{options[:cpu]})") { |v| options[:cpu] = v }
  opts.on("--mem SIZE", String, "Simulated RAM limit, e.g. 1G, 2G (default: #{options[:mem]})") { |v| options[:mem] = v }
  opts.on("--clients N", Integer, "Number of WebSocket clients (default: #{options[:clients]})") { |v| options[:clients] = v }
  opts.on("--channels N", Integer, "ActionCable channels per client (default: #{options[:channels]})") { |v| options[:channels] = v }
  opts.on("--subscriptions N", Integer, "Streams subscribed per channel (default: #{options[:subscriptions]})") { |v| options[:subscriptions] = v }
  opts.on("--broadcasts N", Integer, "Broadcasts to measure (default: #{options[:broadcasts]})") { |v| options[:broadcasts] = v }
  opts.on("--anycable-bin PATH", String, "Path to anycable-go binary") { |v| options[:anycable_bin] = v }
end.parse!

unless File.executable?(options[:anycable_bin])
  found = `command -v anycable-go 2>/dev/null`.strip
  options[:anycable_bin] = found unless found.empty?
end
unless File.executable?(options[:anycable_bin])
  abort "anycable-go binary not found at #{options[:anycable_bin]}. Install it or pass --anycable-bin PATH."
end

if RbConfig::CONFIG["host_os"] =~ /linux/ && Etc.nprocessors >= 16 && system("command -v taskset >/dev/null 2>&1")
  system("taskset", "-cp", "12-15", Process.pid.to_s, out: IO::NULL, err: IO::NULL)
end

def parse_bytes(str)
  case str.strip.upcase
  when /\A(\d+(?:\.\d+)?)\s*G(?:B|IB)?\z/ then ($1.to_f * 1024 * 1024 * 1024).to_i
  when /\A(\d+(?:\.\d+)?)\s*M(?:B|IB)?\z/ then ($1.to_f * 1024 * 1024).to_i
  when /\A(\d+(?:\.\d+)?)\s*K(?:B|IB)?\z/ then ($1.to_f * 1024).to_i
  when /\A(\d+)\z/ then $1.to_i
  else raise ArgumentError, "Invalid --mem value: #{str.inspect}"
  end
end

def free_port
  TCPServer.open("127.0.0.1", 0) { |s| s.addr[1] }
end

def read_proc_mem_mb(pids)
  rss = 0.0
  hwm = 0.0
  Array(pids).compact.each do |pid|
    status = File.read("/proc/#{pid}/status")
    rss += status[/VmRSS:\s+(\d+)\s+kB/, 1].to_i / 1024.0
    hwm += status[/VmHWM:\s+(\d+)\s+kB/, 1].to_i / 1024.0
  rescue StandardError
    nil
  end
  [rss, hwm]
end

def percentile(sorted, pct)
  return 0.0 if sorted.empty?
  idx = ((pct / 100.0) * (sorted.length - 1)).round
  sorted[idx]
end

def fmt_rate(n, unit)
  rounded = n.round
  with_commas = rounded.to_s.reverse.gsub(/(\d{3})(?=\d)/, '\\1,').reverse
  "#{with_commas} #{unit}"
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
  raise "Handshake failed: #{hdr.lines.first}" unless hdr.start_with?("HTTP/1.1 101")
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

def taskset_prefix(cores)
  return [] unless RbConfig::CONFIG["host_os"] =~ /linux/
  return [] unless system("command -v taskset >/dev/null 2>&1")
  avail = Etc.nprocessors
  count = [cores, avail].min
  start_cpu = avail >= count + 8 ? 8 : (avail >= count + 4 ? 4 : 0)
  range = count == 1 ? start_cpu.to_s : "#{start_cpu}-#{start_cpu + count - 1}"
  ["taskset", "-c", range]
end

def boot_stack(mode:, options:, mem_bytes:, redis_url:)
  puma_port = free_port
  ws_port = (mode == "anycable") ? free_port : puma_port
  tmpdir = Dir.mktmpdir("coax-anycable-")
  server_script = File.join(tmpdir, "server.rb")

  File.write(server_script, <<~RUBY)
    $LOAD_PATH.unshift(#{COAX_LIB.inspect})
    require "digest"
    require "redis"
    require "action_controller/railtie"
    require "action_cable/engine"
    require "puma"
    require "puma/server"

    REDIS_URL   = #{redis_url.inspect}
    SUBS_PER_CH = #{options[:subscriptions]}
    CPU_ROUNDS  = #{options[:cpu_rounds]}
    MODE        = #{mode.inspect}

    $ac_redis = Redis.new(url: REDIS_URL)
    $ac_redis_mu = Mutex.new

    class BenchApp < Rails::Application
      config.root = #{tmpdir.inspect}
      config.eager_load = false
      config.secret_key_base = "coax-anycable-secret-key-base-0123456789abcdef"
      config.logger = Logger.new(IO::NULL)
      config.log_level = :error
      config.action_cable.disable_request_forgery_protection = true
      config.action_cable.cable = { "adapter" => "redis", "url" => REDIS_URL }
      config.action_cable.worker_pool_size = #{[options[:cpu], 4].max}
      routes.append do
        mount ActionCable.server => "/cable" unless MODE == "anycable"
        get "/up" => proc { [200, {}, ["ok"]] }
        post "/broadcast" => proc { |env|
          seq = env["QUERY_STRING"][/seq=(\\d+)/, 1].to_i
          payload = { seq: seq, body: "hello from benchmark \#{seq}" }
          if MODE == "anycable"
            msg = JSON.generate(stream: "bench_ch_0_sub_0", data: JSON.generate(payload))
            $ac_redis_mu.synchronize { $ac_redis.publish("__anycable__", msg) }
          else
            ActionCable.server.broadcast("bench_ch_0_sub_0", payload)
          end
          [200, {}, ["ok"]]
        }
        post "/_anycable/connect" => proc { |_env|
          [200, { "content-type" => "application/json" }, [JSON.generate(
            status: 1,
            identifiers: JSON.generate(uid: "u"),
            transmissions: [JSON.generate(type: "welcome")]
          )]]
        }
        post "/_anycable/disconnect" => proc { |_env|
          [200, { "content-type" => "application/json" }, [JSON.generate(status: 1)]]
        }
        post "/_anycable/command" => proc { |env|
          body = JSON.parse(env["rack.input"].read)
          cmd = body["command"]
          raw_ident = body["identifier"]
          ident = JSON.parse(raw_ident)
          ch_idx = ident["channel"][/\\d+\\z/].to_i
          resp = case cmd
                 when "subscribe"
                   streams = SUBS_PER_CH.times.map { |s_idx| "bench_ch_\#{ch_idx}_sub_\#{s_idx}" }
                   { status: 1, streams: streams, transmissions: [JSON.generate(identifier: raw_ident, type: "confirm_subscription")] }
                 when "unsubscribe"
                   { status: 1, stop_streams: true }
                 when "message"
                   data = JSON.parse(body["data"])
                   s = data["blob"].to_s
                   CPU_ROUNDS.times { s = Digest::SHA256.hexdigest(s) }
                   { status: 1, transmissions: [JSON.generate(identifier: raw_ident, message: { seq: data["seq"], digest: s[0, 12] })] }
                 else
                   { status: 1 }
                 end
          [200, { "content-type" => "application/json" }, [JSON.generate(resp)]]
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

    class BenchChannel0 < ApplicationCable::Channel
      def subscribed
        SUBS_PER_CH.times { |s_idx| stream_from "bench_ch_0_sub_\#{s_idx}" }
      end

      def compute(data)
        s = data["blob"].to_s
        CPU_ROUNDS.times { s = Digest::SHA256.hexdigest(s) }
        transmit({ seq: data["seq"], digest: s[0, 12] })
      end
    end

    (1...#{options[:channels]}).each do |ch_idx|
      klass = Class.new(ApplicationCable::Channel) do
        define_method(:subscribed) do
          SUBS_PER_CH.times { |s_idx| stream_from "bench_ch_\#{ch_idx}_sub_\#{s_idx}" }
        end
      end
      Object.const_set("BenchChannel\#{ch_idx}", klass)
    end

    BenchApp.initialize!

    if MODE == "coax" || MODE == "ractor"
      require "coax"
      Coax.install!
      Coax.configuration.auto_configure!(
        cable_config: ActionCable.server.config,
        cpu_count: #{options[:cpu]},
        memory_bytes: #{mem_bytes},
        ractorize: (MODE == "ractor")
      )
      Coax.configuration.max_connects_per_sec = 0.0
      Coax.configuration.max_subscribes_per_sec = 0.0
      if MODE == "ractor"
        BenchChannel0.ractor_safe!
        (1...#{options[:channels]}).each { |ch_idx| Object.const_get("BenchChannel\#{ch_idx}").ractor_safe! }
      end
    end

    server = Puma::Server.new(BenchApp, nil, min_threads: 4, max_threads: 8)
    server.add_tcp_listener("127.0.0.1", #{puma_port})
    server.run.join
  RUBY

  log_path = File.join(tmpdir, "puma.log")
  cmd = taskset_prefix(options[:cpu]) + [RbConfig.ruby, server_script]
  puma_pid = spawn({ "MALLOC_ARENA_MAX" => "2" }, *cmd, out: log_path, err: log_path)

  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 25.0
  loop do
    begin
      res = Net::HTTP.get_response(URI("http://127.0.0.1:#{puma_port}/up"))
      break if res.code == "200"
    rescue StandardError
      raise "Puma failed to boot:\n#{File.read(log_path)}" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      sleep 0.05
    end
  end

  ac_pid = nil
  if mode == "anycable"
    ac_log = File.join(tmpdir, "anycable.log")
    ac_cmd = taskset_prefix(options[:cpu]) + [
      options[:anycable_bin],
      "--host=127.0.0.1",
      "--port=#{ws_port}",
      "--path=/cable",
      "--broadcast_adapter=redis",
      "--redis_url=#{redis_url}",
      "--rpc_host=http://127.0.0.1:#{puma_port}/_anycable",
      "--rpc_concurrency=8",
      "--log_level=error"
    ]
    ac_pid = spawn({ "GOMAXPROCS" => options[:cpu].to_s }, *ac_cmd, out: ac_log, err: ac_log)

    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 15.0
    loop do
      begin
        res = Net::HTTP.get_response(URI("http://127.0.0.1:#{ws_port}/health"))
        break if res.code == "200"
      rescue StandardError
        raise "anycable-go failed to boot:\n#{File.read(ac_log)}" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
        sleep 0.05
      end
    end
  end

  [[puma_pid, ac_pid].compact, puma_port, ws_port, tmpdir]
end

def connect_clients(ws_port, options)
  sub_frames = options[:channels].times.map do |ch_idx|
    ident = JSON.generate(channel: "BenchChannel#{ch_idx}")
    ws_client_frame(JSON.generate(command: "subscribe", identifier: ident))
  end.join

  socks = []
  bufs = {}
  confirmed_counts = Hash.new(0)

  options[:clients].times do
    s, rem = ws_handshake(ws_port)
    s.write(sub_frames)
    socks << s
    bufs[s] = rem
  end

  sub_deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 30.0
  remaining = socks.dup
  until remaining.empty?
    raise "Timed out waiting for subscriptions (#{remaining.size} left)" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > sub_deadline
    ready = IO.select(remaining, nil, nil, 0.2)
    next unless ready
    ready[0].each do |s|
      begin
        bufs[s] << s.read_nonblock(16_384)
      rescue IO::WaitReadable
        next
      end
      extract_frames(bufs[s]).each do |op, payload|
        next unless op == 0x1
        if payload.include?("confirm_subscription")
          confirmed_counts[s] += 1
          remaining.delete(s) if confirmed_counts[s] >= options[:channels]
        end
      end
    end
  end

  [socks, bufs]
end

def run_fanout(mode:, options:, mem_bytes:, redis_url:)
  pids, puma_port, ws_port, tmpdir = boot_stack(mode: mode, options: options, mem_bytes: mem_bytes, redis_url: redis_url)
  socks, bufs = connect_clients(ws_port, options)

  sleep 0.2
  steady_rss, _ = read_proc_mem_mb(pids)

  fanout_ms = []
  delivery_ms = []
  http = Net::HTTP.new("127.0.0.1", puma_port)
  http.start

  total_iters = options[:warmup_broadcasts] + options[:broadcasts]
  total_fanout_s = 0.0

  total_iters.times do |iter|
    warmup = iter < options[:warmup_broadcasts]
    marker = "\"seq\":#{iter}"
    pending = {}
    socks.each { |s| pending[s] = true }

    t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    http.post("/broadcast?seq=#{iter}", "")

    b_deadline = t0 + 15.0
    until pending.empty?
      raise "Broadcast #{iter} timed out (#{pending.size} left)" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > b_deadline
      ready = IO.select(pending.keys, nil, nil, 0.1)
      next unless ready
      now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      dt = (now - t0) * 1000.0
      ready[0].each do |s|
        begin
          bufs[s] << s.read_nonblock(16_384)
        rescue IO::WaitReadable
          next
        end
        extract_frames(bufs[s]).each do |op, payload|
          next unless op == 0x1
          if payload.include?(marker)
            pending.delete(s)
            delivery_ms << dt unless warmup
          end
        end
      end
    end
    unless warmup
      elapsed_s = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0
      total_fanout_s += elapsed_s
      fanout_ms << (elapsed_s * 1000.0)
    end
  end

  http.finish rescue nil
  _, peak_rss = read_proc_mem_mb(pids)

  fanout_ms.sort!
  delivery_ms.sort!
  frames_per_sec = (options[:clients] * options[:broadcasts]) / [total_fanout_s, 0.0001].max

  {
    rss_mb: steady_rss,
    peak_mb: peak_rss,
    throughput_num: frames_per_sec,
    throughput: fmt_rate(frames_per_sec, "frames/s"),
    f_p50: percentile(fanout_ms, 50),
    f_p90: percentile(fanout_ms, 90),
    f_p99: percentile(fanout_ms, 99),
    d_p50: percentile(delivery_ms, 50),
    d_p90: percentile(delivery_ms, 90),
    d_p99: percentile(delivery_ms, 99)
  }
ensure
  socks&.each { |s| s.close rescue nil }
  pids&.each do |p|
    Process.kill("KILL", p) rescue nil
    Process.waitpid(p) rescue nil
  end
  FileUtils.rm_rf(tmpdir) if tmpdir
end

def run_cpu_heavy(mode:, options:, mem_bytes:, redis_url:)
  pids, _puma_port, ws_port, tmpdir = boot_stack(mode: mode, options: options, mem_bytes: mem_bytes, redis_url: redis_url)
  socks, bufs = connect_clients(ws_port, options)

  sleep 0.2
  steady_rss, _ = read_proc_mem_mb(pids)

  ident = JSON.generate(channel: "BenchChannel0")
  batch_size = [options[:cpu_batch], socks.size].min
  wave_ms = []
  action_ms = []
  total_actions = 0
  total_s = 0.0

  total_waves = options[:cpu_warmup_waves] + options[:cpu_waves]
  total_waves.times do |w|
    warmup = w < options[:cpu_warmup_waves]
    batch_socks = socks.first(batch_size)
    pending = {}
    t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)

    batch_socks.each_with_index do |s, idx|
      seq = w * batch_size + idx
      pending[s] = "\"seq\":#{seq}"
      frame = ws_client_frame(JSON.generate(
        command: "message",
        identifier: ident,
        data: JSON.generate(action: "compute", seq: seq, blob: "payload-#{seq}")
      ))
      s.write(frame)
    end

    w_deadline = t0 + 30.0
    until pending.empty?
      raise "CPU wave #{w} timed out (#{pending.size} left)" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > w_deadline
      ready = IO.select(pending.keys, nil, nil, 0.1)
      next unless ready
      now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      dt = (now - t0) * 1000.0
      ready[0].each do |s|
        begin
          bufs[s] << s.read_nonblock(16_384)
        rescue IO::WaitReadable
          next
        end
        marker = pending[s]
        extract_frames(bufs[s]).each do |op, payload|
          next unless op == 0x1
          if marker && payload.include?(marker)
            pending.delete(s)
            unless warmup
              action_ms << dt
              total_actions += 1
            end
          end
        end
      end
    end

    unless warmup
      elapsed_s = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0
      total_s += elapsed_s
      wave_ms << (elapsed_s * 1000.0)
    end
  end

  _, peak_rss = read_proc_mem_mb(pids)
  wave_ms.sort!
  action_ms.sort!
  req_per_sec = total_actions / [total_s, 0.0001].max

  {
    rss_mb: steady_rss,
    peak_mb: peak_rss,
    throughput_num: req_per_sec,
    throughput: fmt_rate(req_per_sec, "req/s"),
    f_p50: percentile(wave_ms, 50),
    f_p90: percentile(wave_ms, 90),
    f_p99: percentile(wave_ms, 99),
    d_p50: percentile(action_ms, 50),
    d_p90: percentile(action_ms, 90),
    d_p99: percentile(action_ms, 99)
  }
ensure
  socks&.each { |s| s.close rescue nil }
  pids&.each do |p|
    Process.kill("KILL", p) rescue nil
    Process.waitpid(p) rescue nil
  end
  FileUtils.rm_rf(tmpdir) if tmpdir
end

METRICS = [
  ["Memory (RSS)",          :rss_mb,         false, "less",   "more",   ->(r) { format("%.1f MB", r[:rss_mb]) }],
  ["Peak Memory (RSS)",     :peak_mb,        false, "less",   "more",   ->(r) { format("%.1f MB", r[:peak_mb]) }],
  ["Throughput",            :throughput_num, true,  "more",   "less",   ->(r) { r[:throughput] }],
  ["Fan-Out latency p50",   :f_p50,          false, "faster", "slower", ->(r) { format("%.1f ms", r[:f_p50]) }],
  ["Fan-Out latency p90",   :f_p90,          false, "faster", "slower", ->(r) { format("%.1f ms", r[:f_p90]) }],
  ["Fan-Out latency p99",   :f_p99,          false, "faster", "slower", ->(r) { format("%.1f ms", r[:f_p99]) }],
  ["Delivery latency p50",  :d_p50,          false, "faster", "slower", ->(r) { format("%.1f ms", r[:d_p50]) }],
  ["Delivery latency p90",  :d_p90,          false, "faster", "slower", ->(r) { format("%.1f ms", r[:d_p90]) }],
  ["Delivery latency p99",  :d_p99,          false, "faster", "slower", ->(r) { format("%.1f ms", r[:d_p99]) }]
].freeze

def ratio_num(val, base_val, higher_is_better)
  return nil unless base_val && base_val > 0 && val && val > 0
  (higher_is_better ? (val.to_f / base_val) : (base_val.to_f / val)).round(1)
end

def ratio_tag(x, best_x, better_word, worse_word)
  return "" unless x
  if x == 1.0
    " (1.0×)"
  elsif x > 1.0
    str = format("%.1f× %s", x, better_word)
    best_x && x >= best_x ? " (**#{str}**)" : " (#{str})"
  else
    inv = (1.0 / x).round(1)
    format(" (%.1f× %s)", inv, worse_word)
  end
end

def print_table(rows)
  headers = ["Metric"] + rows.map(&:first)
  puts "| " + headers.join(" | ") + " |"
  puts "|:---|" + rows.map { "---:|" }.join

  base = rows.first&.last
  METRICS.each do |metric_label, key, higher, better_w, worse_w, formatter|
    best_x = rows.drop(1).filter_map { |_, r| ratio_num(r[key], base[key], higher) }.max
    cells = rows.each_with_index.map do |(_, r), idx|
      val_str = formatter.call(r)
      if idx == 0
        val_str
      else
        tag = ratio_tag(ratio_num(r[key], base[key], higher), best_x, better_w, worse_w)
        "#{val_str}#{tag}"
      end
    end
    puts "| #{metric_label} | #{cells.join(' | ')} |"
  end
end

mem_bytes = parse_bytes(options[:mem])
ac_ver = `#{options[:anycable_bin]} -v 2>&1`.strip
modes = [
  ["AnyCable (#{ac_ver.split('-').first})", "anycable"],
  ["Coax", "coax"],
  ["Coax (Ractor)", "ractor"]
]

redis_port = free_port
redis_pid = spawn("redis-server", "--port", redis_port.to_s, "--save", "", "--appendonly", "no", "--loglevel", "warning",
                  out: IO::NULL, err: IO::NULL)
sleep 0.2
redis_url = "redis://127.0.0.1:#{redis_port}/0"

$stdout.sync = true
begin
  puts "### Broadcast fan-out (Redis pub/sub)"
  puts ""
  print_table(modes.map { |label, mode| [label, run_fanout(mode: mode, options: options, mem_bytes: mem_bytes, redis_url: redis_url)] })

  puts ""
  puts "### CPU-heavy channel actions"
  puts ""
  print_table(modes.map { |label, mode| [label, run_cpu_heavy(mode: mode, options: options, mem_bytes: mem_bytes, redis_url: redis_url)] })
ensure
  Process.kill("TERM", redis_pid) rescue nil
  Process.waitpid(redis_pid) rescue nil
end
