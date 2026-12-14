# frozen_string_literal: true

module Coax
  class Configuration
    attr_accessor :enabled,
                  :worker_threads,
                  :heartbeat_interval_ms,
                  :max_write_queue_bytes,
                  :max_frame_size,
                  :max_connects_per_sec,
                  :max_subscribes_per_sec,
                  :max_pending_handshakes,
                  :drain_timeout,
                  :hibernation,
                  :strip_env

    def initialize
      @enabled = true
      @worker_threads = 4
      @heartbeat_interval_ms = 3_000
      @max_write_queue_bytes = 512 * 1024
      @max_frame_size = 1024 * 1024
      @max_connects_per_sec = 0.0    # 0 = unlimited; set e.g. 500.0 for DB-pool protection
      @max_subscribes_per_sec = 0.0  # 0 = unlimited; set e.g. 2000.0 for DB-pool protection
      @max_pending_handshakes = 10_000
      @drain_timeout = 10
      @hibernation = true
      @strip_env = true
    end

    def to_reactor_options
      {
        max_write_queue_bytes: @max_write_queue_bytes,
        max_frame_size: @max_frame_size,
        heartbeat_interval_ms: @heartbeat_interval_ms,
        max_connects_per_sec: @max_connects_per_sec.to_f,
        max_subscribes_per_sec: @max_subscribes_per_sec.to_f,
        max_pending_handshakes: @max_pending_handshakes
      }
    end
  end
end
