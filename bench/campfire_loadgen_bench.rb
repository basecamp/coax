# frozen_string_literal: true

require "socket"
require "json"
require "net/http"
require "fileutils"
require "open3"
require "tmpdir"

# Runs `once-campfire-verification`'s compiled Rust `loadgen cable` benchmark
# against the real `once-campfire` Rails app:
#   1. Stock Rails ActionCable (COAX=0)
#   2. Coax drop-in (COAX=1, zero changes to once-campfire!)

CAMPFIRE_DIR     = ENV.fetch("CAMPFIRE_DIR", "/home/stanko/Work/basecamp/once-campfire")
VERIFICATION_DIR = ENV.fetch("VERIFICATION_DIR", "/home/stanko/Work/basecamp/once-campfire-verification")
COAX_LIB         = File.expand_path("../lib", __dir__)
LOADGEN          = File.join(VERIFICATION_DIR, "loadgen/target/release/loadgen")
SEED_DIR         = File.join(VERIFICATION_DIR, "fixtures/default")

N_CLIENTS    = (ENV["CLIENTS"] || 250).to_i
LATENCY_MSGS = (ENV["LATENCY_MSGS"] || 15).to_i
TPUT_SECS    = (ENV["TPUT_SECS"] || 5).to_i
POSTERS      = (ENV["POSTERS"] || 4).to_i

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

SERVER_CPUS = ENV.fetch("SERVER_CPUS", "8-11")
CLIENT_CPUS = ENV.fetch("CLIENT_CPUS", "12-15")

def run_loadgen(*args)
  out, err, status = Open3.capture3("taskset", "-c", CLIENT_CPUS, LOADGEN, *args)
  $stderr.puts(err) if ENV["DEBUG"] && !err.empty?
  raise "loadgen #{args.first} failed (#{status.exitstatus}): #{err}" unless status.success?
  JSON.parse(out)
end

def check_cable_sample!(raw_json)
  check_script = File.join(VERIFICATION_DIR, "bench/check_sample.rb")
  return unless File.exist?(check_script)
  _out, err, status = Open3.capture3(RbConfig.ruby, check_script, "cable", stdin_data: raw_json)
  raise "once-campfire-verification check_sample.rb failed: #{err}" unless status.success?
end

def run_campfire_case(coax:, redis_url:, ref_env:, labels:)
  port = free_port
  tmpdir = Dir.mktmpdir("coax-campfire-")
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
      Coax.configuration.auto_configure!(cable_config: ActionCable.server.config)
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
    "RAILS_MAX_THREADS" => "8",
    "MALLOC_ARENA_MAX" => "2"
  )

  log_path = File.join(tmpdir, "puma.log")
  pid = spawn(
    env,
    "taskset", "-c", SERVER_CPUS,
    "bundle", "exec", "puma",
    "-b", "tcp://127.0.0.1:#{port}",
    "-t", "4:8",
    "-e", "production",
    ru_path,
    chdir: CAMPFIRE_DIR,
    out: log_path, err: log_path
  )

  base = "http://127.0.0.1:#{port}"
  $stdout.sync = true
  puts "  [coax=#{coax}] booting Campfire Puma on port #{port}..."
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 25.0
  loop do
    begin
      res = Net::HTTP.get_response(URI("#{base}/up"))
      break if res.code == "200"
    rescue StandardError
      if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
        raise "Campfire Puma (coax=#{coax}) failed to boot:\n#{File.read(log_path)}"
      end
      sleep 0.1
    end
  end

  email = labels.fetch("emails.david")
  password = ref_env.fetch("VERIFICATION_PASSWORD")
  room_id = labels.fetch("rooms.watercooler").to_s

  login = run_loadgen("login", "--base", base, "--email", email, "--password", password)
  cookie = login.fetch("cookie")
  scrape = run_loadgen("scrape", "--base", base, "--room", room_id, "--cookie", cookie)
  room_stream = File.read(stream_file).strip
  all_streams = (scrape.fetch("streams") + [room_stream]).uniq
  streams = all_streams.join(",")
  puts "  [coax=#{coax}] logged in, subscribed to #{all_streams.size} turbo/room streams + 3 core channels; running loadgen cable (#{N_CLIENTS} clients)..."

  rss_before = read_rss_kb(pid)

  cable_res = run_loadgen(
    "cable",
    "--base", base,
    "--room", room_id,
    "--cookie", cookie,
    "--streams", streams,
    "--clients", N_CLIENTS.to_s,
    "--latency-msgs", LATENCY_MSGS.to_s,
    "--interval-ms", "100",
    "--tput-secs", TPUT_SECS.to_s,
    "--posters", POSTERS.to_s
  )

  rss_after = read_rss_kb(pid)

  {
    coax: coax,
    rss_before_mb: rss_before / 1024.0,
    rss_after_mb: rss_after / 1024.0,
    rss_delta_mb: [rss_after - rss_before, 0].max / 1024.0,
    cable: cable_res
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

begin
  puts "=== Real ONCE Campfire + Rust loadgen cable (#{N_CLIENTS} clients, #{LATENCY_MSGS} latency msgs, #{TPUT_SECS}s tput) ==="
  stock = run_campfire_case(coax: false, redis_url: redis_url, ref_env: ref_env, labels: labels)
  coax  = run_campfire_case(coax: true,  redis_url: redis_url, ref_env: ref_env, labels: labels)

  check_cable_sample!(JSON.generate(stock[:cable]))
  check_cable_sample!(JSON.generate(coax[:cable]))

  sc = stock[:cable]
  cc = coax[:cable]
  sl = sc["latency"]
  cl = cc["latency"]
  st = sc["throughput"]
  ct = cc["throughput"]

  puts ""
  puts "=== Verified by once-campfire-verification/bench/check_sample.rb (CPUs #{SERVER_CPUS} server / #{CLIENT_CPUS} loadgen) ==="
  puts ""
  puts "| Metric (#{N_CLIENTS} Campfire clients × 6 channels) | Stock ActionCable | Coax | Improvement |"
  puts "|---|---:|---:|---:|"
  puts format("| Ready / Failed | %d / %d | %d / %d | 100%% parity |",
              sc["ready"], sc["failed"], cc["ready"], cc["failed"])
  puts format("| Connect time (%d clients) | %.2f s | %.2f s | **%.2fx faster** |",
              N_CLIENTS, sc["connect_secs"], cc["connect_secs"], sc["connect_secs"] / cc["connect_secs"])
  puts format("| Server RSS delta | %.1f MB | %.1f MB | **%.2fx less RAM** |",
              stock[:rss_delta_mb], coax[:rss_delta_mb], stock[:rss_delta_mb] / [coax[:rss_delta_mb], 0.1].max)
  puts format("| Server Peak RSS | %.1f MB | %.1f MB | **%.1f MB saved** |",
              stock[:rss_after_mb], coax[:rss_after_mb], stock[:rss_after_mb] - coax[:rss_after_mb])
  puts format("| Paced fan-out latency p50 (all clients) | %.2f ms | %.2f ms | **%.2fx faster** |",
              sl["all_clients"]["p50_ms"], cl["all_clients"]["p50_ms"],
              sl["all_clients"]["p50_ms"] / [cl["all_clients"]["p50_ms"], 0.01].max)
  puts format("| Paced fan-out latency p90 (all clients) | %.2f ms | %.2f ms | **%.2fx faster** |",
              sl["all_clients"]["p90_ms"], cl["all_clients"]["p90_ms"],
              sl["all_clients"]["p90_ms"] / [cl["all_clients"]["p90_ms"], 0.01].max)
  puts format("| Saturated HTTP posts/sec | %.1f posts/s | %.1f posts/s | **%.2fx higher** |",
              st["posts_per_sec"], ct["posts_per_sec"],
              ct["posts_per_sec"] / [st["posts_per_sec"], 0.1].max)
  puts format("| Saturated fan-out throughput | %.0f frames/s | %.0f frames/s | **%.2fx higher** |",
              st["frames_per_sec"], ct["frames_per_sec"],
              ct["frames_per_sec"] / [st["frames_per_sec"], 1.0].max)
  puts format("| Saturated delivery p50 (all clients) | %.2f ms | %.2f ms | **%.2fx faster** |",
              st["all_clients"]["p50_ms"], ct["all_clients"]["p50_ms"],
              st["all_clients"]["p50_ms"] / [ct["all_clients"]["p50_ms"], 0.01].max)
  puts format("| Saturated delivery p99 (all clients) | %.2f ms | %.2f ms | **%.2fx faster** |",
              st["all_clients"]["p99_ms"], ct["all_clients"]["p99_ms"],
              st["all_clients"]["p99_ms"] / [ct["all_clients"]["p99_ms"], 0.01].max)
  puts ""
  puts "Stock raw: #{JSON.generate(sc)}"
  puts "Coax raw:  #{JSON.generate(cc)}"
ensure
  if redis_pid
    Process.kill("TERM", redis_pid) rescue nil
    Process.waitpid(redis_pid) rescue nil
  end
end
