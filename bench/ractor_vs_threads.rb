# frozen_string_literal: true

$LOAD_PATH.unshift File.expand_path("../lib", __dir__)

require "socket"
require "json"
require "digest"
require "etc"
require "coax"

# Benchmarks ActionCable RPC actions over real WebSockets:
#   - Coax Thread Pool (GVL-bound, N threads)
#   - Coax Ractor Pool (Parallel Ractors sharing 1 frozen C11 Coax::Native::Reactor)

N_WORKERS = (ENV["WORKERS"] || [Etc.nprocessors, 4].min).to_i
N_CLIENTS = (ENV["CLIENTS"] || (N_WORKERS * 4)).to_i
N_MSGS    = (ENV["MSGS"] || 16).to_i

def ws_client_frame(payload)
  bytes = payload.b
  len = bytes.bytesize
  hdr = len < 126 ? [0x81, 0x80 | len].pack("CC") : [0x81, 0x80 | 126, len].pack("CCn")
  mask = "\x12\x34\x56\x78".b
  mb = mask.bytes
  masked = bytes.bytes.each_with_index.map { |b, i| b ^ mb[i & 3] }.pack("C*")
  hdr + mask + masked
end

def ws_read_frame(sock)
  h2 = sock.read(2)
  return nil unless h2 && h2.bytesize == 2
  len = h2.getbyte(1) & 0x7F
  len = sock.read(2).unpack1("n") if len == 126
  len = sock.read(8).unpack1("Q>") if len == 127
  len > 0 ? sock.read(len) : +""
end

class CpuBenchConn < Coax::ConnectionBase
  identified_by :user_id
  def connect
    self.user_id = env["HTTP_X_USER_ID"]
  end
end

class CryptoRpcChannel < Coax::ChannelBase
  ractor_safe!

  def subscribed
    stream_from "crypto_bench"
  end

  def sign_payload(data)
    blob = data["blob"]
    digest = nil
    256.times { digest = Digest::SHA256.hexdigest(blob) }
    transmit(sig: digest, user: connection.user_id)
  end
end

def run_rpc_bench(use_ractors:)
  cfg = Coax::Configuration.new
  cfg.heartbeat_interval_ms = 60_000
  cfg.worker_threads = use_ractors ? 2 : N_WORKERS
  cfg.ractor_workers = use_ractors ? N_WORKERS : 0

  eng = Coax::Engine.new(cfg)
  eng.start

  ident = JSON.generate(channel: "CryptoRpcChannel")
  sub_frame = ws_client_frame(JSON.generate(command: "subscribe", identifier: ident))

  clients = N_CLIENTS.times.map do |i|
    s_srv, s_cli = UNIXSocket.pair
    eng.attach_socket(s_srv, connection_class: CpuBenchConn, env: { "HTTP_X_USER_ID" => "u#{i}" })
    ws_read_frame(s_cli) # welcome
    s_cli.write(sub_frame)
    ws_read_frame(s_cli) # confirm_subscription
    s_cli
  end

  rpc_frame = ws_client_frame(JSON.generate(
    command: "message",
    identifier: ident,
    data: JSON.generate(action: "sign_payload", blob: "x" * 4096)
  ))

  total_rpcs = N_CLIENTS * N_MSGS
  t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)

  clients.each do |cli|
    N_MSGS.times { cli.write(rpc_frame) }
  end
  clients.each do |cli|
    N_MSGS.times { ws_read_frame(cli) }
  end

  elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0

  clients.each(&:close)
  eng.stop

  {
    elapsed_ms: elapsed * 1000.0,
    rpcs_per_sec: total_rpcs / elapsed,
    total_rpcs: total_rpcs
  }
end

puts "=== Coax ActionCable RPCs (SHA-256 signing): Threads (1 GVL) vs. Ractors (#{N_WORKERS} workers) ==="
puts "Clients: #{N_CLIENTS} | RPCs/client: #{N_MSGS} | Total RPCs: #{N_CLIENTS * N_MSGS}"
puts ""

threads_res = run_rpc_bench(use_ractors: false)
ractors_res = run_rpc_bench(use_ractors: true)
speedup = ractors_res[:rpcs_per_sec] / threads_res[:rpcs_per_sec]

puts "| Mode | Total Time | RPC Throughput | Speedup |"
puts "|---|---:|---:|---:|"
puts format("| Coax Threads (%d threads, 1 GVL) | %.1f ms | %.0f RPC/s | 1.00x |",
            N_WORKERS, threads_res[:elapsed_ms], threads_res[:rpcs_per_sec])
puts format("| Coax Ractors (%d parallel Ractors) | %.1f ms | %.0f RPC/s | **%.2fx faster** |",
            N_WORKERS, ractors_res[:elapsed_ms], ractors_res[:rpcs_per_sec], speedup)
