# frozen_string_literal: true

$LOAD_PATH.unshift File.expand_path("../lib", __dir__)

require "minitest/autorun"
require "socket"
require "json"
require "securerandom"
require "rbconfig"
require "coax"

if RbConfig::CONFIG["host_os"] =~ /mswin|mingw|cygwin/
  unless defined?(UNIXSocket)
    class UNIXSocket; end
  end
  class << UNIXSocket
    remove_method :pair if method_defined?(:pair)
    def pair
      srv = TCPServer.new("127.0.0.1", 0)
      port = srv.addr[1]
      cli = TCPSocket.new("127.0.0.1", port)
      acc = srv.accept
      srv.close
      [acc, cli]
    end
  end
end

module WsTestHelper
  # Build a masked RFC 6455 client frame
  def ws_client_frame(payload, opcode: 0x1, fin: true)
    bytes = payload.b
    len = bytes.bytesize
    b0 = (fin ? 0x80 : 0x00) | (opcode & 0x0F)
    hdr = if len < 126
            [b0, 0x80 | len].pack("CC")
          elsif len <= 65_535
            [b0, 0x80 | 126, len].pack("CCn")
          else
            [b0, 0x80 | 127, len].pack("CCQ>")
          end
    mask = Random.bytes(4)
    mb = mask.bytes
    masked = bytes.bytes.each_with_index.map { |b, i| b ^ mb[i & 3] }.pack("C*")
    hdr + mask + masked
  end

  # Read one unmasked server-to-client RFC 6455 frame with timeout
  def ws_read_frame(sock, timeout: 2.0)
    ready = IO.select([sock], nil, nil, timeout)
    return nil unless ready

    h2 = sock.read(2)
    return nil unless h2 && h2.bytesize == 2

    b0, b1 = h2.unpack("CC")
    opcode = b0 & 0x0F
    len = b1 & 0x7F
    if len == 126
      len = sock.read(2).unpack1("n")
    elsif len == 127
      len = sock.read(8).unpack1("Q>")
    end
    payload = len > 0 ? sock.read(len) : +""
    [opcode, payload]
  rescue Errno::ECONNRESET, Errno::ECONNABORTED, IOError
    nil
  end

  def ws_read_json(sock, timeout: 2.0, skip_pings: true)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
    loop do
      rem = deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC)
      return nil if rem <= 0
      op, payload = ws_read_frame(sock, timeout: rem)
      return nil unless op
      next if op == 0xA # PONG
      return { "__close__" => payload.unpack1("n") } if op == 0x8
      next unless op == 0x1
      parsed = JSON.parse(payload)
      next if skip_pings && parsed["type"] == "ping"
      return parsed
    end
  end
end
