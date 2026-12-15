# frozen_string_literal: true

require "socket"
require "json"
require "net/http"
require "fileutils"
require "open3"
require "tmpdir"

# Compares unmodified `once-campfire` (`main`) Stock ActionCable vs Coax
# on simulated 1-core (`taskset -c 8`) and 4-core (`taskset -c 8-11`) machines
# across escalating client counts using `once-campfire-verification`'s Rust `loadgen cable`.

CAMPFIRE_DIR     = ENV.fetch("CAMPFIRE_DIR", "/home/stanko/Work/basecamp/once-campfire")
VERIFICATION_DIR = ENV.fetch("VERIFICATION_DIR", "/home/stanko/Work/basecamp/once-campfire-verification")
COAX_LIB         = File.expand_path("../lib", __dir__)
LOADGEN          = File.join(VERIFICATION_DIR, "loadgen/target/release/loadgen")
CHECK_SAMPLE     = File.join(VERIFICATION_DIR, "bench/check_sample.rb")
SEED_DIR         = File.join(VERIFICATION_DIR, "fixtures/default")

CLIENT_CPUS  = ENV.fetch("CLIENT_CPUS", "12-15")
LATENCY_MSGS = (ENV["LATENCY_MSGS"] || 10).to_i
TPUT_SECS    = (ENV["TPUT_SECS"] || 4).to_i
POSTERS      = (ENV["POSTERS"] || 4).to_i

$stdout.sync = true

def free_port
  TCPServer.open("127.0.0.1", 0) { |s| s.addr[1] }
end

def read_rss_kb(pid)
  status_path = "/proc/#{pid}/status"
  return 0 unless File.readable?(status_path)
  File.read(status_path)[/VmRSS:\s+(\d+)\s+kB/, 1].to_i
rescue StandardError
  0
end

def load_ref_env
  File.readlines(File.join(SEED_DIR, "reference.env"), chomp: true)
      .reject { |l| l.empty? || l.start_with?("#") }
      .to_h { |l| l.split("=", 2) }
end

def run_loadgen(*args)
  out, err, status = Open3.capture3("taskset", "-c", CLIENT_CPUS, LOADGEN, *args)
  raise "loadgen #{args.first} failed (#{status.exitstatus}): #{err}" unless status.success?
  JSON.parse(out)
end

def check_cable_sample(raw_json)
  return true unless File.exist?(CHECK_SAMPLE)
  _out, _err, status = Open3.capture3(RbConfig.ruby, CHECK_SAMPLE, "cable", stdin_data: raw_json)
  status.success?
end

def run_case(cores:, server_cpus:, clients:, coax:, redis_url:, ref_env:, labels:)
  port = free_port
  tmpdir = Dir.mktmpdir("coax-cf-scale-")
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
    if ENV["COAX"] == "1"
      $LOAD_PATH.unshift(#{COAX_LIB.inspect})
      require "coax"
      Coax.install!
      Coax.configuration.auto_configure!(cable_config: ActionCable.server.config, cpu_count: #{cores})
      Coax.configuration.max_connects_per_sec = 0.0
      Coax.configuration.max_subscribes_per_sec = 0.0
    end
    run Rails.application
  RUBY

  env = ref_env.merge(
    "COAX" => coax ? "1" : "0",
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
      if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
        raise "Puma failed to boot:\n#{File.read(log_path)}"
      end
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

  rss_before = read_rss_kb(pid)

  cable_res = run_loadgen(
    "cable",
    "--base", base,
    "--room", room_id,
    "--cookie", cookie,
    "--streams", streams,
    "--clients", clients.to_s,
    "--latency-msgs", LATENCY_MSGS.to_s,
    "--interval-ms", "100",
    "--tput-secs", TPUT_SECS.to_s,
    "--posters", POSTERS.to_s
  )

  rss_after = read_rss_kb(pid)
  verified = check_cable_sample(JSON.generate(cable_res))

  {
    cores: cores,
    clients: clients,
    coax: coax,
    verified: verified,
    ready: cable_res["ready"],
    failed: cable_res["failed"],
    connect_secs: cable_res["connect_secs"],
    rss_delta_mb: [rss_after - rss_before, 0].max / 1024.0,
    rss_peak_mb: rss_after / 1024.0,
    kb_per_client: [rss_after - rss_before, 0].max.to_f / clients,
    paced_p50_ms: cable_res.dig("latency", "all_clients", "p50_ms"),
    sat_posts_sec: cable_res.dig("throughput", "posts_per_sec"),
    sat_frames_sec: cable_res.dig("throughput", "frames_per_sec"),
    sat_p50_ms: cable_res.dig("throughput", "all_clients", "p50_ms"),
    sat_p99_ms: cable_res.dig("throughput", "all_clients", "p99_ms")
  }
ensure
  if pid
    Process.kill("KILL", pid) rescue nil
    Process.waitpid(pid) rescue nil
  end
  FileUtils.rm_rf(tmpdir) if tmpdir
end

ref_env = load_ref_env
labels  = JSON.parse(File.read(File.join(SEED_DIR, "labels.json")))

redis_port = free_port
redis_pid = spawn(
  "redis-server", "--port", redis_port.to_s, "--save", "", "--appendonly", "no", "--loglevel", "warning",
  out: IO::NULL, err: IO::NULL
)
sleep 0.2
redis_url = "redis://127.0.0.1:#{redis_port}/0"

client_levels = (ENV["LEVELS"] || "250,500,1000").split(",").map(&:to_i)
profiles = [
  { cores: 1, cpus: "8" },
  { cores: 4, cpus: "8-11" }
]

begin
  puts "=== ONCE Campfire (main) 1-Core vs 4-Core Benchmark: Stock ActionCable vs. Coax ==="
  puts "(Each client subscribes to all 6 Campfire channels; validated by once-campfire-verification/bench/check_sample.rb)"
  puts ""

  profiles.each do |prof|
    puts "#### #{prof[:cores]}-Core Server (`taskset -c #{prof[:cpus]}`)"
    puts ""
    puts "| Clients (×6 ch) | Mode | Ready/Fail | Verified | Connect | RSS Delta | Peak RSS | KB/client | Sat. Posts/s | Sat. Frames/s | Sat. p50 | Sat. p99 |"
    puts "|---:|---|---:|:---:|---:|---:|---:|---:|---:|---:|---:|---:|"

    client_levels.each do |n|
      [false, true].each do |coax|
        r = run_case(cores: prof[:cores], server_cpus: prof[:cpus], clients: n, coax: coax,
                     redis_url: redis_url, ref_env: ref_env, labels: labels)
        mode = coax ? "**Coax**" : "Stock"
        puts format("| %d | %s | %d / %d | %s | %.2fs | %.1f MB | %.1f MB | %.0f KB | %.1f/s | %.0f/s | %.1f ms | %.1f ms |",
                    n, mode, r[:ready], r[:failed], r[:verified] ? "PASS" : "FAIL",
                    r[:connect_secs], r[:rss_delta_mb], r[:rss_peak_mb], r[:kb_per_client],
                    r[:sat_posts_sec].to_f, r[:sat_frames_sec].to_f, r[:sat_p50_ms].to_f, r[:sat_p99_ms].to_f)
      end
    end
    puts ""
  end
ensure
  if redis_pid
    Process.kill("TERM", redis_pid) rescue nil
    Process.waitpid(redis_pid) rescue nil
  end
end
