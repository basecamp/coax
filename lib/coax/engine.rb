# frozen_string_literal: true

require "json"
begin
  RUBY_VERSION =~ /(\d+\.\d+)/
  require_relative "#{Regexp.last_match(1)}/coax_ext"
rescue LoadError
  require_relative "coax_ext"
end
require_relative "configuration"
require_relative "adapter_bridge"
require_relative "connection_proxy"
require_relative "channel_proxy"
require_relative "ractor_pool"

module Coax
  class Engine
    attr_reader :config, :reactor, :adapter_bridge, :channel_runtime

    def initialize(config = Coax.configuration, pubsub_adapter: nil)
      @config = config
      @reactor = Coax::Native::Reactor.new(config.to_reactor_options)
      @adapter_bridge = AdapterBridge.new(self, pubsub_adapter)
      @channel_runtime = ChannelRuntime.new(self, config)

      @conn_mutex = Mutex.new
      @connections = {} # conn_id => ConnectionRecord
      @gate_mutexes = Array.new(16) { Mutex.new }

      @pinned_mutex = Mutex.new
      @pinned_listeners = {} # stream => [{conn_id:, ident:, cb:, coder:}]
      @pinned_by_conn = {}   # conn_id => { stream => count }
      @has_pinned_listeners = false

      @internal_mutex = Mutex.new
      @internal_listeners = {} # stream => [{conn_id:, cb:}]
      @internal_by_conn = {}   # conn_id => [stream, ...]
      @has_internal_listeners = false

      worker_count = [@config.worker_threads.to_i, 1].max
      @worker_queues = Array.new(worker_count) { Thread::Queue.new }
      @workers = []
      @ractor_pool = nil
      @dispatcher = nil
      @beat_thread = nil
      @running = false
      @seed = 1
      @hibernated_count = 0
      @pinned_count = 0
    end

    def start
      return self if @running
      @running = true

      if @config.ractor_workers.to_i > 0 && defined?(Ractor)
        on_ractor_complete = ->(conn_id, bytes) {
          rec = @conn_mutex.synchronize { @connections[conn_id] }
          rec&.dequeue_pending_message!(bytes.to_i)
        }
        @ractor_pool = RactorPool.new(@reactor, size: @config.ractor_workers.to_i, on_complete: on_ractor_complete)
        @ractor_pool.start
      end

      @reactor.start

      @worker_queues.each_with_index do |queue, i|
        @workers << Thread.new(queue, i) do |q, idx|
          Thread.current.name = "coax-worker-#{idx}"
          worker_loop(q)
        end
      end

      @dispatcher = Thread.new do
        Thread.current.name = "coax-dispatcher"
        dispatcher_loop
      end

      @beat_thread = Thread.new do
        Thread.current.name = "coax-beat"
        beat_loop
      end
      self
    end

    def stop(drain_timeout: nil)
      return unless @running
      if drain_timeout && drain_timeout > 0
        drain!(timeout: drain_timeout)
        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + drain_timeout
        while stats[:active_connections] > 0 && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
          sleep 0.05
        end
      end

      @running = false
      @reactor.stop
      @dispatcher&.join(2)
      @dispatcher = nil
      @beat_thread&.wakeup rescue nil
      @beat_thread&.join(2)
      @beat_thread = nil

      @worker_queues.each { |q| q.push(:shutdown) }
      @workers.each { |w| w.join(2) }
      @workers.clear

      @ractor_pool&.stop
      @ractor_pool = nil

      @adapter_bridge.shutdown
      @conn_mutex.synchronize { @connections.clear }
      @pinned_mutex.synchronize do
        @pinned_listeners.clear
        @pinned_by_conn.clear
        @has_pinned_listeners = false
      end
      @internal_mutex.synchronize do
        @internal_listeners.clear
        @internal_by_conn.clear
        @has_internal_listeners = false
      end
    end

    def running?
      @running
    end

    # Rack hijack entrypoint — returns in microseconds so Puma threads never stall!
    def handle_rack_upgrade(env, connection_class:, server: nil)
      start unless @running

      req_method = env["REQUEST_METHOD"]
      upgrade = env["HTTP_UPGRADE"]
      connection = env["HTTP_CONNECTION"]
      ws_key = env["HTTP_SEC_WEBSOCKET_KEY"]
      ws_ver = env["HTTP_SEC_WEBSOCKET_VERSION"]

      unless (req_method.nil? || req_method == "GET") &&
             upgrade && upgrade.casecmp?("websocket") &&
             Coax::Native.ws_header_has_token?(connection, "upgrade") &&
             valid_ws_key?(ws_key) &&
             (ws_ver.nil? || ws_ver == "13")
        return [400, { "content-type" => "text/plain" }, ["Bad WebSocket Upgrade Request"]]
      end

      # Honor ActionCable's request origin / CSRF protection before hijacking
      unless allow_request_origin?(env, server)
        log_warn("Request origin not allowed: #{env['HTTP_ORIGIN']}")
        return [403, { "content-type" => "text/plain" }, ["Forbidden"]]
      end

      # Stampede admission gate + connect rate limit: shed immediately with jittered Retry-After
      # instead of hijacking and sleeping inside shared worker threads.
      unless @reactor.try_admit?
        retry_after = Coax::Native.stampede_retry_after(@seed += 1)
        return [
          503,
          { "content-type" => "text/plain", "retry-after" => retry_after.to_s },
          ["Service Temporarily Unavailable"]
        ]
      end

      admitted = true
      handed_off = false
      io = nil

      begin
        unless @reactor.take_connect_token?
          retry_after = Coax::Native.stampede_retry_after(@seed += 1)
          return [
            503,
            { "content-type" => "text/plain", "retry-after" => retry_after.to_s },
            ["Service Temporarily Unavailable"]
          ]
        end

        hijack = env["rack.hijack"]
        unless hijack
          return [501, { "content-type" => "text/plain" }, ["Rack hijack not supported"]]
        end

        protocol = Coax::Native.ws_select_protocol(env["HTTP_SEC_WEBSOCKET_PROTOCOL"])
        handshake_resp = Coax::Native.ws_handshake_response(ws_key, protocol)

        # Snapshot Rack env before hijacking/returning [-1, {}, []] so Puma recycling `env`
        # cannot wipe headers/cookies before the worker thread runs `connect`.
        env_snapshot = env.dup
        env_snapshot.delete("rack.hijack")
        env_snapshot.delete("rack.hijack_io")
        env_snapshot.delete("puma.socket")

        io = hijack.call
        record = nil
        conn_id = nil
        @conn_mutex.synchronize do
          conn_id = @reactor.add_fd(io.fileno, handshake_resp, true)
          if conn_id
            record = ConnectionRecord.new(
              conn_id: conn_id,
              engine: self,
              connection_class: connection_class,
              env: env_snapshot,
              protocol: protocol,
              server: server,
              max_pre_auth_messages: @config.max_pre_auth_messages,
              max_pre_auth_bytes: @config.max_pre_auth_bytes,
              max_pending_messages: @config.max_pending_messages_per_connection,
              max_pending_bytes: @config.max_pending_bytes_per_connection,
              max_subscriptions: @config.max_subscriptions_per_connection,
              state_mutex: @gate_mutexes[conn_id & 15]
            )
            @connections[conn_id] = record
          end
        end

        return [-1, {}, []] unless conn_id

        worker_queue_for(conn_id).push([:connect, record, server])
        handed_off = true

        [-1, {}, []]
      ensure
        io&.close rescue nil
        @reactor.handshake_done if admitted && !handed_off
      end
    end

    # Direct socket attach helper (for tests & standalone servers without Rack)
    def attach_socket(io, connection_class:, env: {}, protocol: "actioncable-v1-json", handshake_response: nil, server: nil)
      start unless @running
      return nil unless @reactor.try_admit?

      admitted = true
      handed_off = false

      begin
        return nil unless @reactor.take_connect_token?

        env_snapshot = env.dup
        env_snapshot.delete("rack.hijack")
        env_snapshot.delete("rack.hijack_io")
        env_snapshot.delete("puma.socket")

        record = nil
        conn_id = nil
        @conn_mutex.synchronize do
          conn_id = @reactor.add_fd(io.fileno, handshake_response, true)
          if conn_id
            record = ConnectionRecord.new(
              conn_id: conn_id,
              engine: self,
              connection_class: connection_class,
              env: env_snapshot,
              protocol: protocol,
              server: server,
              max_pre_auth_messages: @config.max_pre_auth_messages,
              max_pre_auth_bytes: @config.max_pre_auth_bytes,
              max_pending_messages: @config.max_pending_messages_per_connection,
              max_pending_bytes: @config.max_pending_bytes_per_connection,
              max_subscriptions: @config.max_subscriptions_per_connection,
              state_mutex: @gate_mutexes[conn_id & 15]
            )
            @connections[conn_id] = record
          end
        end
        return nil unless conn_id

        worker_queue_for(conn_id).push([:connect, record, server])
        handed_off = true
        conn_id
      ensure
        io&.close rescue nil
        @reactor.handshake_done if admitted && !handed_off
      end
    end

    def send_text(conn_id, str)
      @reactor.send_text(conn_id, str)
    end

    def close_conn(conn_id, code = 1000, reason = nil)
      @reactor.close_conn(conn_id, code, reason)
    end

    def subscribe(conn_id, stream, identifier)
      @reactor.subscribe(conn_id, stream, identifier)
    end

    def unsubscribe(conn_id, stream, identifier)
      @reactor.unsubscribe(conn_id, stream, identifier)
      remove_pinned_listener(conn_id, stream, identifier)
    end

    def unsubscribe_identifier(conn_id, identifier)
      @reactor.unsubscribe_identifier(conn_id, identifier)
      remove_pinned_listeners_for_ident(conn_id, identifier)
    end

    def subscribe_pinned(conn_id, stream, identifier, callback, coder)
      activated = false
      raw_limit = @config.max_subscriptions_per_connection
      limit = (raw_limit.is_a?(Numeric) && raw_limit.finite?) ? raw_limit.to_i : 0

      @pinned_mutex.synchronize do
        list = (@pinned_listeners[stream] ||= [])
        existing_idx = list.index { |e| e[:conn_id] == conn_id && e[:ident] == identifier }
        if existing_idx
          list[existing_idx][:active] = false
          list[existing_idx] = { conn_id: conn_id, ident: identifier, cb: callback, coder: coder, active: true }
          return true
        end

        conn_streams = (@pinned_by_conn[conn_id] ||= {})
        if limit > 0 && conn_streams.values.sum >= limit
          @pinned_listeners.delete(stream) if list.empty?
          return false
        end

        activated = list.empty?
        list << { conn_id: conn_id, ident: identifier, cb: callback, coder: coder, active: true }
        conn_streams[stream] = conn_streams.fetch(stream, 0) + 1
        @has_pinned_listeners = true
      end
      @adapter_bridge.on_stream_activated(stream) if activated
      true
    end

    def subscribe_internal_channel(record, stream_name)
      return if stream_name.nil? || stream_name.empty? || record.closed?
      cb = ->(raw) {
        data = raw.is_a?(String) ? JSON.parse(raw) : raw
        if data.is_a?(Hash) && data["type"] == "disconnect"
          reconnect = data.key?("reconnect") ? data["reconnect"] : true
          record.close(reason: "remote", reconnect: reconnect)
        end
      }
      activated = false
      @internal_mutex.synchronize do
        list = (@internal_listeners[stream_name] ||= [])
        return if list.any? { |e| e[:conn_id] == record.conn_id }
        activated = list.empty?
        list << { conn_id: record.conn_id, cb: cb }
        streams = (@internal_by_conn[record.conn_id] ||= [])
        streams << stream_name unless streams.include?(stream_name)
        @has_internal_listeners = true
      end
      @adapter_bridge.on_stream_activated(stream_name) if activated
    end

    # Zero-copy native C broadcast + optional internal/pinned Ruby callbacks
    def broadcast_raw(stream, json_payload)
      @reactor.broadcast(stream, json_payload)

      if @has_internal_listeners
        internal = @internal_mutex.synchronize do
          list = @internal_listeners[stream]
          list ? list.dup : nil
        end
        internal&.each do |entry|
          begin
            entry[:cb].call(json_payload)
          rescue StandardError
            nil
          end
        end
      end

      return unless @has_pinned_listeners

      listeners = @pinned_mutex.synchronize do
        list = @pinned_listeners[stream]
        list ? list.dup : nil
      end
      return if listeners.nil? || listeners.empty?

      listeners.each do |entry|
        begin
          next unless entry[:active]
          rec = @conn_mutex.synchronize { @connections[entry[:conn_id]] }
          next unless rec && !rec.closed?
          decoded = entry[:coder] ? entry[:coder].decode(json_payload) : json_payload
          entry[:cb].call(decoded)
        rescue StandardError
          nil
        end
      end
    end

    def broadcast(stream, payload)
      @adapter_bridge.broadcast(stream, payload)
    end

    def drain!(timeout: @config.drain_timeout)
      @reactor.drain((timeout.to_f * 1000).to_i)
    end

    def stats
      st = @reactor.stats
      @conn_mutex.synchronize do
        st[:ruby_connection_records] = @connections.size
        st[:hibernated_channels] = @hibernated_count
        st[:pinned_channels] = @pinned_count
        st[:ractor_workers] = @ractor_pool ? @ractor_pool.size : 0
      end
      st
    end

    def connection_record(conn_id)
      @conn_mutex.synchronize { @connections[conn_id] }
    end

    private

    def dispatcher_loop
      while @running
        begin
          evt = @reactor.pop_event(100)
          next unless evt

          type, conn_id, close_code, data = evt
          case type
          when :message
            record = @conn_mutex.synchronize { @connections[conn_id] }
            next unless record
            bytes = data ? data.bytesize : 0
            case record.enqueue_pending_message!(bytes)
            when :ok
              worker_queue_for(conn_id).push([:message, conn_id, data, record, bytes])
            when :overflow
              log_warn("Per-connection message queue limit exceeded for connection #{conn_id}")
              record.mark_closed!
              close_conn(conn_id, 1008, "message queue exceeded")
            end
          when :close
            record = @conn_mutex.synchronize { @connections[conn_id] }
            record&.mark_closing_early!
            worker_queue_for(conn_id).push([:close, conn_id, close_code])
          when :stream_activated
            @adapter_bridge.on_stream_activated(data)
          when :stream_deactivated
            @adapter_bridge.on_stream_deactivated(data)
          end
        rescue StandardError => e
          log_warn("Dispatcher error: #{e.class}: #{e.message}")
        end
      end
    end

    def worker_queue_for(conn_id)
      @worker_queues[(conn_id & 0xFFFFFFFF) % @worker_queues.size]
    end

    def worker_loop(queue)
      while (job = queue.pop)
        break if job == :shutdown

        begin
          case job[0]
          when :connect
            handle_connect(job[1], job[2])
          when :message
            handed_to_ractor = false
            begin
              handed_to_ractor = handle_message(job[1], job[2], bytes: job[4].to_i) == :ractor
            ensure
              job[3]&.dequeue_pending_message!(job[4].to_i) unless handed_to_ractor
            end
          when :close
            handle_close(job[1], job[2])
          end
        rescue StandardError => e
          log_warn("Worker error (#{job[0]}): #{e.class}: #{e.message}")
        end
      end
    end

    def handle_connect(record, server)
      return unless record.begin_connect!

      rejected = true
      conn_obj = record.materialize_connection(server: server)

      catch(:coax_rejected) do
        begin
          conn_obj.connect if conn_obj.respond_to?(:connect)
          rejected = false
        rescue StandardError => e
          unless defined?(ActionCable::Connection::Authorization::UnauthorizedError) &&
                 e.is_a?(ActionCable::Connection::Authorization::UnauthorizedError)
            log_warn("Connection#connect raised #{e.class}: #{e.message}")
          end
          rejected = true
        end
      end

      unless rejected
        record.capture_identifiers_from!(conn_obj)
        # Tier 1: Strip Rack env / Request / Cookies immediately after connect!
        record.strip_env! if @config.strip_env
        begin
          if conn_obj.respond_to?(:subscribe_to_internal_channel, true)
            conn_obj.send(:subscribe_to_internal_channel)
          else
            record.subscribe_internal_channel!
          end
        rescue StandardError => e
          log_warn("Connection#subscribe_to_internal_channel raised #{e.class}: #{e.message}")
        end
      end

      status, buffered = record.finish_connect!(rejected: rejected)

      case status
      when :rejected
        record.close(reason: "unauthorized", reconnect: false)
        return
      when :closed_after_connect
        if overrides_disconnect?(record.connection_class)
          conn_obj.disconnect rescue nil
        end
        return
      when :ok
        # Retain connection object (with stripped env) if subclass overrides `beat`
        # (e.g. Campfire's periodic session-revocation check).
        if overrides_beat?(record.connection_class)
          record.beat_connection = conn_obj unless record.closed?
        end

        # Send bog-standard ActionCable welcome frame
        record.transmit(type: "welcome")

        # Replay any frames pipelined after HTTP 101
        buffered.each { |raw_json| process_authenticated_message(record, raw_json) }
      end
    ensure
      @reactor.handshake_done
    end

    def handle_message(conn_id, raw_json, bytes: 0)
      record = @conn_mutex.synchronize { @connections[conn_id] }
      return unless record

      case record.gate_incoming_message(raw_json)
      when :closed, :buffered
        return
      when :overflow
        record.close(reason: "unauthorized", reconnect: false)
        return
      when :ready
        process_authenticated_message(record, raw_json, bytes: bytes)
      end
    end

    def process_authenticated_message(record, raw_json, bytes: 0)
      return if record.closed?
      return unless raw_json.is_a?(String) && !raw_json.empty?

      msg = JSON.parse(raw_json)
      return unless msg.is_a?(Hash)

      command = msg["command"]
      identifier = msg["identifier"]
      return unless identifier.is_a?(String)

      if has_command_callbacks?(record.connection_class)
        conn_obj = record.materialize_connection(server: record.server)
        result = nil
        begin
          conn_obj.run_callbacks(:command) do
            result = dispatch_authenticated_command(record, command, identifier, msg, bytes: bytes, allow_ractor: false)
          end
        rescue StandardError => e
          if defined?(ActionCable::Connection::Authorization::UnauthorizedError) &&
             e.is_a?(ActionCable::Connection::Authorization::UnauthorizedError)
            record.close(reason: "unauthorized", reconnect: false)
          else
            log_warn("Connection command callback error: #{e.class}: #{e.message}")
          end
        end
        return result
      end

      dispatch_authenticated_command(record, command, identifier, msg, bytes: bytes, allow_ractor: true)
    rescue JSON::ParserError
      nil
    end

    def dispatch_authenticated_command(record, command, identifier, msg, bytes: 0, allow_ractor: true)
      return if record.closed?
      conn_id = record.conn_id

      case command
      when "subscribe"
        global_sub_rate = @config.max_subscribes_per_sec.to_f
        per_conn_rate = global_sub_rate > 0.0 ? [global_sub_rate / 2.0, 40.0].max : 0.0
        raw_sub_cap = @config.max_subscriptions_per_connection
        per_conn_burst = (raw_sub_cap.is_a?(Numeric) && raw_sub_cap.finite? && raw_sub_cap.to_i > 0) ? [raw_sub_cap.to_i, 128].min : 128
        mode = @channel_runtime.subscribe(record, identifier, server: record.server) do
          record.take_subscribe_token?(per_conn_rate, per_conn_burst) && @reactor.take_subscribe_token?
        end
        @conn_mutex.synchronize do
          @hibernated_count += 1 if mode == :hibernated
          @pinned_count += 1 if mode == :pinned
        end
      when "unsubscribe"
        @ractor_pool&.sync_connection!(conn_id)
        removed_kind = @channel_runtime.unsubscribe(record, identifier, server: record.server)
        @conn_mutex.synchronize do
          @hibernated_count -= 1 if removed_kind == :hibernated && @hibernated_count > 0
          @pinned_count -= 1 if removed_kind == :pinned && @pinned_count > 0
        end
      when "message"
        data = msg["data"]
        return unless data.is_a?(String)
        kind, target = record.lookup_channel(identifier)
        if allow_ractor && @ractor_pool && kind == :hibernated && record.all_identifiers_ractor_shareable?
          klass = target
          pref = klass.respond_to?(:coax_ractor_safe?) ? klass.coax_ractor_safe? : nil
          use_ractor = pref.nil? ? @config.ractor_default_channels : (pref == true)
          if use_ractor && !overrides_action_dispatch?(klass)
            parsed_data = JSON.parse(data)
            action = parsed_data.is_a?(Hash) ? (parsed_data["action"] || "receive") : nil
            if action.is_a?(String) && klass.respond_to?(:coax_processable_action?) && klass.coax_processable_action?(action)
              if @ractor_pool.dispatch(conn_id, klass.name, identifier, data, record.identifiers, action, bytes: bytes, channel_class: klass)
                return :ractor
              else
                @channel_runtime.perform_message(record, identifier, data, server: record.server)
              end
            end
          else
            @channel_runtime.perform_message(record, identifier, data, server: record.server)
          end
        else
          @channel_runtime.perform_message(record, identifier, data, server: record.server)
        end
      end
      nil
    end

    def handle_close(conn_id, _close_code)
      @ractor_pool&.sync_connection!(conn_id)

      record = @conn_mutex.synchronize { @connections.delete(conn_id) }
      return unless record

      should_disconnect = record.mark_closed_for_teardown!

      remove_all_internal_listeners_for_conn(conn_id)
      remove_all_pinned_listeners_for_conn(conn_id)
      hib_n, pin_n = @channel_runtime.teardown_connection(record)

      @conn_mutex.synchronize do
        @hibernated_count = [@hibernated_count - hib_n, 0].max
        @pinned_count = [@pinned_count - pin_n, 0].max
      end

      # Only materialize Ruby Connection if connect completed and disconnect is overridden
      if should_disconnect && overrides_disconnect?(record.connection_class)
        conn_obj = record.materialize_connection
        conn_obj.disconnect rescue nil
      end
    end

    def has_command_callbacks?(klass)
      klass.respond_to?(:_command_callbacks) && !klass._command_callbacks.empty?
    end

    def overrides_action_dispatch?(klass)
      if klass.method_defined?(:perform_action)
        owner = klass.instance_method(:perform_action).owner
        return true unless defined?(ActionCable::Channel::Base) && owner == ActionCable::Channel::Base
      end
      if klass.private_method_defined?(:processable_action?) || klass.method_defined?(:processable_action?)
        owner = klass.instance_method(:processable_action?).owner
        return true unless defined?(ActionCable::Channel::Base) && owner == ActionCable::Channel::Base
      end
      false
    end

    def valid_ws_key?(key)
      key.is_a?(String) && key.bytesize == 24 && key.match?(/\A[A-Za-z0-9+\/]{22}==\z/)
    end

    def overrides_disconnect?(klass)
      return false unless klass.method_defined?(:disconnect)
      owner = klass.instance_method(:disconnect).owner
      return false if defined?(ActionCable::Connection::Base) && owner == ActionCable::Connection::Base
      return false if owner == Coax::ConnectionBase
      true
    end

    def overrides_beat?(klass)
      return false unless klass.method_defined?(:beat)
      owner = klass.instance_method(:beat).owner
      return false if defined?(ActionCable::Connection::Base) && owner == ActionCable::Connection::Base
      return false if owner == Coax::ConnectionExtensions || owner == Coax::ConnectionBase
      true
    end

    def beat_loop
      interval = [@config.heartbeat_interval_ms.to_f / 1000.0, 0.2].max
      while @running
        sleep interval
        break unless @running

        beat_conns = @conn_mutex.synchronize do
          @connections.values.filter_map { |r| r.closed? ? nil : r.beat_connection }
        end
        beat_conns.each do |conn|
          begin
            conn.beat
          rescue StandardError
            nil
          end
        end
      end
    end

    def remove_pinned_listener(conn_id, stream, identifier)
      return unless @has_pinned_listeners
      deactivated = false
      @pinned_mutex.synchronize do
        list = @pinned_listeners.fetch(stream, nil)
        if list
          before = list.size
          list.reject! do |e|
            if e[:conn_id] == conn_id && e[:ident] == identifier
              e[:active] = false
              true
            else
              false
            end
          end
          removed_count = before - list.size
          if removed_count > 0
            if (conn_streams = @pinned_by_conn[conn_id])
              rem = conn_streams.fetch(stream, 0) - removed_count
              rem > 0 ? (conn_streams[stream] = rem) : conn_streams.delete(stream)
              @pinned_by_conn.delete(conn_id) if conn_streams.empty?
            end
            if list.empty?
              @pinned_listeners.delete(stream)
              deactivated = true
            end
          end
        end
        @has_pinned_listeners = !@pinned_listeners.empty?
      end
      @adapter_bridge.on_stream_deactivated(stream) if deactivated
    end

    def remove_pinned_listeners_for_ident(conn_id, identifier)
      return unless @has_pinned_listeners
      deactivated_streams = []
      @pinned_mutex.synchronize do
        conn_streams = @pinned_by_conn[conn_id]
        return unless conn_streams && !conn_streams.empty?
        conn_streams.keys.each do |stream|
          list = @pinned_listeners.fetch(stream, nil)
          next unless list
          before = list.size
          list.reject! do |e|
            if e[:conn_id] == conn_id && e[:ident] == identifier
              e[:active] = false
              true
            else
              false
            end
          end
          removed_count = before - list.size
          next if removed_count == 0
          rem = conn_streams.fetch(stream, 0) - removed_count
          rem > 0 ? (conn_streams[stream] = rem) : conn_streams.delete(stream)
          if list.empty?
            @pinned_listeners.delete(stream)
            deactivated_streams << stream
          end
        end
        @pinned_by_conn.delete(conn_id) if conn_streams.empty?
        @has_pinned_listeners = !@pinned_listeners.empty?
      end
      deactivated_streams.each { |s| @adapter_bridge.on_stream_deactivated(s) }
    end

    def remove_all_internal_listeners_for_conn(conn_id)
      return unless @has_internal_listeners
      deactivated_streams = []
      @internal_mutex.synchronize do
        streams = @internal_by_conn.delete(conn_id)
        return unless streams
        streams.each do |stream|
          list = @internal_listeners.fetch(stream, nil)
          next unless list
          removed = list.reject! { |e| e[:conn_id] == conn_id }
          if removed && list.empty?
            @internal_listeners.delete(stream)
            deactivated_streams << stream
          end
        end
        @has_internal_listeners = !@internal_listeners.empty?
      end
      deactivated_streams.each { |s| @adapter_bridge.on_stream_deactivated(s) }
    end

    def remove_all_pinned_listeners_for_conn(conn_id)
      return unless @has_pinned_listeners
      deactivated_streams = []
      @pinned_mutex.synchronize do
        conn_streams = @pinned_by_conn.delete(conn_id)
        return unless conn_streams
        conn_streams.each_key do |stream|
          list = @pinned_listeners.fetch(stream, nil)
          next unless list
          removed = list.reject! do |e|
            if e[:conn_id] == conn_id
              e[:active] = false
              true
            else
              false
            end
          end
          if removed && list.empty?
            @pinned_listeners.delete(stream)
            deactivated_streams << stream
          end
        end
        @has_pinned_listeners = !@pinned_listeners.empty?
      end
      deactivated_streams.each { |s| @adapter_bridge.on_stream_deactivated(s) }
    end

    def allow_request_origin?(env, server)
      return true unless server && server.respond_to?(:config)
      cfg = server.config
      return true if cfg.respond_to?(:disable_request_forgery_protection) && cfg.disable_request_forgery_protection

      origin = env["HTTP_ORIGIN"]
      return false if origin.nil? || origin.empty?

      proto = (env["HTTPS"] == "on" || env["rack.url_scheme"] == "https") ? "https" : "http"
      allow_same = cfg.respond_to?(:allow_same_origin_as_host) ? cfg.allow_same_origin_as_host : true
      if allow_same && env["HTTP_HOST"] && origin == "#{proto}://#{env['HTTP_HOST']}"
        return true
      end

      allowed = cfg.respond_to?(:allowed_request_origins) ? cfg.allowed_request_origins : nil
      if allowed
        return Array(allowed).any? { |pattern| pattern === origin }
      end

      false
    end

    def log_warn(msg)
      logger = @config.logger
      logger.warn("[Coax] #{msg}") if logger && logger.respond_to?(:warn)
    end
  end
end
