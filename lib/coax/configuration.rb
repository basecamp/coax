# frozen_string_literal: true

require "etc"
begin
  require "active_support/core_ext/numeric/bytes"
  require "active_support/core_ext/numeric/time"
rescue LoadError
  # Optional when running standalone without ActiveSupport
end

module Coax
  class Configuration
    OPTION_NAMES = %i[
      enabled
      io_threads
      worker_threads
      ractor_workers
      ractor_default_channels
      heartbeat_interval_ms
      max_write_queue_bytes
      max_frame_size
      max_connects_per_sec
      max_subscribes_per_sec
      max_pending_handshakes
      max_subscriptions_per_connection
      max_pending_events
      max_pending_event_bytes
      max_pending_messages_per_connection
      max_pending_bytes_per_connection
      max_pre_auth_messages
      max_pre_auth_bytes
      close_timeout_ms
      drain_timeout
      hibernation
      strip_env
      logger
    ].freeze

    attr_reader(*OPTION_NAMES)
    attr_reader :auto_configured, :detected_nofile_limit, :detected_db_pool_size, :detected_ractorize

    OPTION_NAMES.each do |name|
      define_method(:"#{name}=") do |val|
        @explicit[name] = true
        if name == :heartbeat_interval_ms && duration?(val)
          val = val.in_milliseconds.round
        end
        instance_variable_set(:"@#{name}", val)
      end
    end

    def heartbeat_interval
      @heartbeat_interval_ms / 1000.0
    end

    def heartbeat_interval=(val)
      @explicit[:heartbeat_interval_ms] = true
      @heartbeat_interval_ms =
        if duration?(val)
          val.in_milliseconds.round
        else
          (val.to_f * 1000).round
        end
    end

    def initialize
      @explicit = {}
      @auto_configured = false
      @detected_nofile_limit = nil
      @detected_db_pool_size = nil
      @detected_ractorize = false

      @enabled = true
      @io_threads = 1
      @worker_threads = 4
      @ractor_workers = 0 # Opt-in (or auto-enabled when Rails `config.ractorize = true`)
      @ractor_default_channels = false
      @heartbeat_interval_ms = 3_000
      @max_write_queue_bytes = 512 * 1024
      @max_frame_size = 1024 * 1024
      @max_connects_per_sec = 0.0
      @max_subscribes_per_sec = 0.0
      @max_pending_handshakes = 10_000
      @max_subscriptions_per_connection = 1_024
      @max_pending_events = 65_536
      @max_pending_event_bytes = 32 * 1024 * 1024
      @max_pending_messages_per_connection = 128
      @max_pending_bytes_per_connection = 4 * 1024 * 1024
      @max_pre_auth_messages = 64
      @max_pre_auth_bytes = 64 * 1024
      @close_timeout_ms = 5_000
      @drain_timeout = 10
      @hibernation = true
      @strip_env = true
      @logger = nil
    end

    def explicit?(name)
      @explicit[name.to_sym] == true
    end

    # Auto-tune defaults from the host machine and Rails/ActionCable configuration.
    # Any option explicitly set by the user always takes precedence.
    def auto_configure!(rails_config: nil, cable_config: nil, db_pool_size: nil, nofile_limit: nil,
                        cpu_count: nil, memory_bytes: nil, ractorize: nil)
      cpus = cpu_count || detect_cpu_count
      nofile = nofile_limit || detect_nofile_limit
      mem = memory_bytes || detect_memory_bytes
      pool = db_pool_size || detect_db_pool_size
      ractorized = ractorize.nil? ? detect_rails_ractorize(rails_config) : (ractorize == true)

      @detected_nofile_limit = nofile
      @detected_db_pool_size = pool
      @detected_ractorize = ractorized

      # 0. Native C11 I/O reactor threads: shard connections across multiple cores off-GVL.
      unless explicit?(:io_threads)
        @io_threads = [[cpus / 2, 1].max, 4].min
      end

      # 1. Worker threads: respect ActionCable worker_pool_size, capped below DB pool
      #    so ActionCable never starves regular Puma HTTP requests.
      unless explicit?(:worker_threads)
        base_workers =
          if cable_config && cable_config.respond_to?(:worker_pool_size) && cable_config.worker_pool_size.to_i > 0
            cable_config.worker_pool_size.to_i
          else
            [cpus, 4].min
          end

        if pool && pool > 0
          safe_cap = pool >= 4 ? [(pool * 0.6).floor, 1].max : [pool - 1, 1].max
          @worker_threads = [base_workers, safe_cap].min
        else
          @worker_threads = [base_workers, 1].max
        end
      end

      # 2. Pending handshakes: cap safely below OS RLIMIT_NOFILE, reserving headroom
      #    for Puma HTTP sockets, DB connections, and open files.
      unless explicit?(:max_pending_handshakes)
        if nofile && nofile > 0
          reserve = [256, (nofile * 0.2).to_i].max
          headroom = [nofile - reserve, 64].max
          @max_pending_handshakes = [headroom, 10_000].min
        end
      end

      # 3. Stampede rate limits: scale smoothly with DB pool size (or CPUs if no AR).
      unless explicit?(:max_connects_per_sec)
        @max_connects_per_sec =
          if pool && pool > 0
            [pool * 40.0, 100.0].max
          else
            [cpus * 250.0, 500.0].max
          end
      end

      unless explicit?(:max_subscribes_per_sec)
        @max_subscribes_per_sec =
          if pool && pool > 0
            [pool * 120.0, 300.0].max
          else
            [cpus * 750.0, 1_500.0].max
          end
      end

      # 4. Slow-consumer, subscription, and event-queue caps: scale sensibly with RAM & CPUs.
      unless explicit?(:max_write_queue_bytes)
        if mem && mem < (1024 * 1024 * 1024)
          @max_write_queue_bytes = 256 * 1024
        end
      end

      unless explicit?(:max_subscriptions_per_connection)
        @max_subscriptions_per_connection = (mem && mem < (1024 * 1024 * 1024)) ? 256 : 1_024
      end

      unless explicit?(:max_pending_events)
        @max_pending_events =
          if mem && mem < (1024 * 1024 * 1024)
            16_384
          else
            [[cpus * 16_384, 32_768].max, 131_072].min
          end
      end

      unless explicit?(:max_pending_event_bytes)
        if mem && mem < (1024 * 1024 * 1024)
          @max_pending_event_bytes = 16 * 1024 * 1024
        end
      end

      # 5. Rails Ractor mode (`config.ractorize = true` / `Rails.application.ractorize!`):
      #    auto-enable parallel Ractor workers and default stateless channels to Ractors.
      if ractorized
        unless explicit?(:ractor_workers)
          @ractor_workers = [[cpus, 1].max, 16].min
        end
        unless explicit?(:ractor_default_channels)
          @ractor_default_channels = true
        end
      end

      # 6. Logger: inherit ActionCable or Rails logger if not set explicitly.
      unless explicit?(:logger)
        @logger =
          if cable_config && cable_config.respond_to?(:logger) && cable_config.logger
            cable_config.logger
          elsif defined?(Rails) && Rails.respond_to?(:logger)
            Rails.logger
          end
      end

      @auto_configured = true
      self
    end

    def low_nofile_warning?
      @detected_nofile_limit && @detected_nofile_limit < 4096
    end

    def to_reactor_options
      {
        io_threads: @io_threads,
        max_write_queue_bytes: normalize_uint32_limit(@max_write_queue_bytes),
        max_frame_size: normalize_uint32_limit(@max_frame_size),
        heartbeat_interval_ms: @heartbeat_interval_ms.to_i,
        max_connects_per_sec: normalize_rate(@max_connects_per_sec),
        max_subscribes_per_sec: normalize_rate(@max_subscribes_per_sec),
        max_pending_handshakes: normalize_uint32_limit(@max_pending_handshakes),
        max_subscriptions_per_connection: normalize_uint32_limit(@max_subscriptions_per_connection),
        max_pending_events: normalize_uint32_limit(@max_pending_events),
        max_pending_event_bytes: normalize_uint32_limit(@max_pending_event_bytes),
        close_timeout_ms: @close_timeout_ms.to_i
      }
    end

    private

    def duration?(val)
      defined?(ActiveSupport::Duration) && val.is_a?(ActiveSupport::Duration)
    end

    def unlimited?(val)
      val == Float::INFINITY || (val.respond_to?(:infinite?) && val.infinite? == 1)
    end

    def normalize_rate(val)
      return 0.0 if val.nil? || unlimited?(val)
      f = val.to_f
      f > 0.0 ? f : 0.0
    end

    def normalize_uint32_limit(val)
      return 0xFFFF_FFFF if unlimited?(val)
      val.to_i
    end

    def detect_cpu_count
      [Etc.nprocessors, 1].max
    rescue StandardError
      2
    end

    def detect_nofile_limit
      return nil unless Process.respond_to?(:getrlimit) && defined?(Process::RLIMIT_NOFILE)
      soft, _hard = Process.getrlimit(Process::RLIMIT_NOFILE)
      soft.to_i > 0 ? soft.to_i : nil
    rescue StandardError
      nil
    end

    def detect_memory_bytes
      if File.readable?("/proc/meminfo")
        kb = File.read("/proc/meminfo")[/MemTotal:\s+(\d+)\s+kB/, 1]
        return kb.to_i * 1024 if kb
      end
      nil
    rescue StandardError
      nil
    end

    def detect_db_pool_size
      if defined?(ActiveRecord::Base) && ActiveRecord::Base.respond_to?(:connection_db_config)
        cfg = ActiveRecord::Base.connection_db_config
        if cfg
          size =
            if cfg.respond_to?(:max_connections)
              cfg.max_connections.to_i
            elsif cfg.respond_to?(:pool)
              cfg.pool.to_i
            end
          return size if size && size > 0
        end
      end
      env_threads = ENV["RAILS_MAX_THREADS"]
      return env_threads.to_i if env_threads && env_threads.to_i > 0
      nil
    rescue StandardError
      nil
    end

    def detect_rails_ractorize(rails_config)
      cfg = rails_config || (defined?(Rails) && Rails.respond_to?(:application) && Rails.application&.config)
      return false unless cfg && cfg.respond_to?(:ractorize)
      cfg.ractorize == true
    rescue StandardError
      false
    end
  end
end
