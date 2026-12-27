# frozen_string_literal: true

require "json"

module Coax
  # Lightweight socket facade for Rails 8.2+ ActionCable::Connection::Base
  # which delegates :env, :request, :protocol, :perform_work to @socket.
  class SocketFacade
    attr_reader :env, :request, :protocol, :logger

    def initialize(record, env:, request:, protocol:, logger:)
      @record = record
      @env = env
      @request = request
      @protocol = protocol
      @logger = logger
    end

    def transmit(cable_message)
      @record.transmit(cable_message)
    end

    def close(reason: nil, reconnect: true)
      @record.close(reason: reason, reconnect: reconnect)
    end

    def alive?
      !@record.closed?
    end

    def perform_work(receiver, method, *args)
      receiver.public_send(method, *args)
    end
  end

  # Minimal subscriptions facade so ActionCable::Channel::Base#reject_subscription
  # (`connection.subscriptions.remove_subscription(self)`) runs unsubscribed callbacks cleanly.
  class SubscriptionsFacade
    def remove_subscription(channel)
      return unless channel && channel.respond_to?(:unsubscribe_from_channel)
      return if channel.instance_variable_get(:@_coax_unsubscribing)
      channel.instance_variable_set(:@_coax_unsubscribing, true)
      channel.unsubscribe_from_channel
    rescue StandardError
      nil
    end

    def unsubscribe_from_all; end
  end

  # Lightweight connection record implementing ActionCable::Connection::Base semantics
  # with Tier 1 automatic Rack `env` stripping after `connect` finishes.
  class ConnectionRecord
    MAX_PRE_AUTH_BUFFER = 64
    MAX_PRE_AUTH_BYTES = 64 * 1024
    MAX_IDENTS_PER_STREAM = 16

    attr_reader :conn_id, :connection_class, :identifiers, :protocol, :server
    attr_reader :pinned_channels, :hibernated_identifiers
    attr_accessor :env_stripped, :beat_connection

    def initialize(conn_id:, engine:, connection_class:, env:, protocol:, server: nil,
                   max_pre_auth_messages: MAX_PRE_AUTH_BUFFER,
                   max_pre_auth_bytes: MAX_PRE_AUTH_BYTES,
                   max_pending_messages: 128,
                   max_pending_bytes: 4 * 1024 * 1024,
                   max_subscriptions: 1_024,
                   state_mutex: nil)
      @conn_id = conn_id
      @engine = engine
      @connection_class = connection_class
      @protocol = protocol
      @server = server
      @env = env
      @identifiers = {}
      @pinned_channels = {}       # identifier_str => channel instance (stateful/custom callback)
      @hibernated_identifiers = {} # identifier_str => channel_class (dehydrated!)
      @sub_generations = {}       # identifier_str => Integer generation
      @next_sub_gen = 0
      @stream_idents = {}         # stream => { identifier_str => true }
      @total_stream_subs = 0
      @max_subscriptions = (max_subscriptions.is_a?(Numeric) && max_subscriptions.finite? && max_subscriptions.to_i > 0) ? max_subscriptions.to_i : 0
      @env_stripped = false
      @beat_connection = nil
      @state_mutex = state_mutex || Mutex.new
      @connect_in_flight = false
      @connected = false
      @closed = false
      @closing_early = false
      @disconnect_run = false
      @max_pre_auth_messages = normalize_limit(max_pre_auth_messages, MAX_PRE_AUTH_BUFFER)
      @max_pre_auth_bytes = normalize_limit(max_pre_auth_bytes, MAX_PRE_AUTH_BYTES)
      @max_pending_messages = normalize_limit(max_pending_messages, 128)
      @max_pending_bytes = normalize_limit(max_pending_bytes, 4 * 1024 * 1024)
      @pending_messages = 0
      @pending_bytes = 0
      @pre_auth_buffer = []
      @pre_auth_bytes = 0
      @sub_tokens = nil
      @sub_tokens_at = nil
    end

    def enqueue_pending_message!(bytes)
      @state_mutex.synchronize do
        return :closed if @closed || (!@connected && @closing_early)
        max_msgs = @connected ? @max_pending_messages : @max_pre_auth_messages
        max_bytes = @connected ? @max_pending_bytes : @max_pre_auth_bytes
        if @pending_messages >= max_msgs ||
           (@pending_bytes + bytes) > max_bytes
          return :overflow
        end
        @pending_messages += 1
        @pending_bytes += bytes
        :ok
      end
    end

    def dequeue_pending_message!(bytes)
      @state_mutex.synchronize do
        @pending_messages -= 1 if @pending_messages > 0
        @pending_bytes = [@pending_bytes - bytes, 0].max
      end
    end

    def subscribed?(identifier_str)
      @state_mutex.synchronize do
        @hibernated_identifiers.key?(identifier_str) || @pinned_channels.key?(identifier_str)
      end
    end

    def connected?
      @state_mutex.synchronize { @connected }
    end

    # Marks socket closed as soon as dispatcher receives :close, before worker picks up :connect.
    def mark_closing_early!
      @state_mutex.synchronize do
        @closing_early = true
        @pre_auth_buffer = nil
        @pre_auth_bytes = 0
      end
    end

    # Returns false if connection was already closed before connect started.
    def begin_connect!
      @state_mutex.synchronize do
        return false if @closed || @closing_early
        @connect_in_flight = true
        true
      end
    end

    # Completes connect phase atomically against concurrent handle_close.
    # Returns:
    #   [:ok, buffered_messages]    — connection is open and authenticated
    #   [:closed_after_connect, []] — closed while connect was in flight (run deferred disconnect)
    #   [:rejected, []]             — connect rejected
    def finish_connect!(rejected:)
      @state_mutex.synchronize do
        @connect_in_flight = false
        if rejected
          @pre_auth_buffer = nil
          @pre_auth_bytes = 0
          return [:rejected, []]
        end
        if @closed || @closing_early
          @pre_auth_buffer = nil
          @pre_auth_bytes = 0
          if @disconnect_run
            return [:rejected, []]
          end
          @disconnect_run = true
          return [:closed_after_connect, []]
        end
        @connected = true
        buf = @pre_auth_buffer
        @pre_auth_buffer = nil
        @pre_auth_bytes = 0
        [:ok, buf || []]
      end
    end

    # Atomically marks closed and returns whether teardown should invoke disconnect now.
    def mark_closed_for_teardown!
      @state_mutex.synchronize do
        @closed = true
        @closing_early = true
        @pre_auth_buffer = nil
        @pre_auth_bytes = 0
        @beat_connection = nil
        should_run = @connected && !@disconnect_run
        @disconnect_run = true if should_run
        should_run
      end
    end

    # Synchronized channel registry helpers (guards against concurrent worker threads on same conn)
    def subscription_limit_reached?(identifier_str, limit)
      @state_mutex.synchronize do
        already = @hibernated_identifiers.key?(identifier_str) || @pinned_channels.key?(identifier_str)
        !already && (@hibernated_identifiers.size + @pinned_channels.size) >= limit
      end
    end

    def register_channel!(identifier_str, hibernatable:, channel_class:, channel:)
      @state_mutex.synchronize do
        return :closed if @closed
        @next_sub_gen += 1
        @sub_generations[identifier_str] = @next_sub_gen
        if hibernatable
          @hibernated_identifiers[identifier_str] = channel_class
          @pinned_channels.delete(identifier_str)
          :hibernated
        else
          @pinned_channels[identifier_str] = channel
          @hibernated_identifiers.delete(identifier_str)
          :pinned
        end
      end
    end

    def unregister_channel!(identifier_str)
      @state_mutex.synchronize do
        @sub_generations.delete(identifier_str)
        untrack_identifier_streams_locked(identifier_str)
        if (pinned = @pinned_channels.delete(identifier_str))
          [:pinned, pinned]
        elsif (klass = @hibernated_identifiers.delete(identifier_str))
          [:hibernated, klass]
        else
          [:none, nil]
        end
      end
    end

    def track_stream_subscription(stream, identifier_str)
      @state_mutex.synchronize do
        idents = @stream_idents[stream]
        return true if idents && idents.key?(identifier_str)
        return false if idents && idents.size >= MAX_IDENTS_PER_STREAM
        return false if @max_subscriptions > 0 && @total_stream_subs >= @max_subscriptions
        (@stream_idents[stream] ||= {})[identifier_str] = true
        @total_stream_subs += 1
        true
      end
    end

    def untrack_stream_subscription(stream, identifier_str)
      @state_mutex.synchronize do
        idents = @stream_idents[stream]
        if idents && idents.delete(identifier_str)
          @total_stream_subs -= 1 if @total_stream_subs > 0
          @stream_idents.delete(stream) if idents.empty?
        end
      end
    end

    def untrack_identifier_streams(identifier_str)
      @state_mutex.synchronize { untrack_identifier_streams_locked(identifier_str) }
    end

    def untrack_identifier_streams_locked(identifier_str)
      @stream_idents.delete_if do |_stream, idents|
        if idents.delete(identifier_str)
          @total_stream_subs -= 1 if @total_stream_subs > 0
        end
        idents.empty?
      end
    end

    def subscription_generation(identifier_str)
      @state_mutex.synchronize { @sub_generations[identifier_str] }
    end

    def subscription_active?(identifier_str, gen = nil)
      @state_mutex.synchronize do
        return false if @closed || @closing_early
        cur = @sub_generations[identifier_str]
        return false unless cur
        gen.nil? || cur == gen
      end
    end

    # Per-connection subscribe token bucket so one client cannot exhaust the global bucket.
    def take_subscribe_token?(rate_per_sec, burst)
      return true if rate_per_sec <= 0.0
      now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      @state_mutex.synchronize do
        if @sub_tokens.nil?
          @sub_tokens = burst.to_f
          @sub_tokens_at = now
        elsif now > @sub_tokens_at
          @sub_tokens = [@sub_tokens + (now - @sub_tokens_at) * rate_per_sec, burst.to_f].min
          @sub_tokens_at = now
        end
        if @sub_tokens >= 1.0
          @sub_tokens -= 1.0
          true
        else
          false
        end
      end
    end

    def lookup_channel(identifier_str)
      @state_mutex.synchronize do
        if (pinned = @pinned_channels[identifier_str])
          [:pinned, pinned]
        elsif (klass = @hibernated_identifiers[identifier_str])
          [:hibernated, klass]
        else
          [:none, nil]
        end
      end
    end

    def promote_to_pinned!(identifier_str, channel)
      @state_mutex.synchronize do
        return false if @closed
        @hibernated_identifiers.delete(identifier_str)
        @pinned_channels[identifier_str] = channel
        true
      end
    end

    def drain_channels!
      @state_mutex.synchronize do
        pinned = @pinned_channels.values
        hib = @hibernated_identifiers.dup
        @pinned_channels.clear
        @hibernated_identifiers.clear
        @sub_generations.clear
        @stream_idents.clear
        @total_stream_subs = 0
        [pinned, hib]
      end
    end

    # Buffer frames that arrive before Connection#connect finishes authorization.
    # Returns :ready, :buffered, :overflow, or :closed.
    def gate_incoming_message(raw_json)
      @state_mutex.synchronize do
        return :closed if @closed
        return :ready if @connected
        return :closed if @closing_early
        bytes = raw_json.is_a?(String) ? raw_json.bytesize : 0
        if @pre_auth_buffer.size >= @max_pre_auth_messages ||
           (@pre_auth_bytes + bytes) > @max_pre_auth_bytes
          return :overflow
        end
        @pre_auth_buffer << raw_json
        @pre_auth_bytes += bytes
        :buffered
      end
    end

    # Marks connection authenticated after connect succeeds and returns any buffered frames.
    def mark_connected!
      @state_mutex.synchronize do
        return [] if @closed || @closing_early
        @connected = true
        buf = @pre_auth_buffer
        @pre_auth_buffer = nil
        @pre_auth_bytes = 0
        buf || []
      end
    end

    def env
      @env || @minimal_env
    end

    def remote_ip
      (@env && (@env["HTTP_X_FORWARDED_FOR"] || @env["REMOTE_ADDR"])) || @remote_ip
    end

    def path
      (@env && @env["PATH_INFO"]) || @path
    end

    def strip_env!
      return if @env_stripped || @env.nil?
      return if @connection_class.respond_to?(:coax_retain_env?) && @connection_class.coax_retain_env?

      @remote_ip = @env["HTTP_X_FORWARDED_FOR"] || @env["REMOTE_ADDR"]
      @path = @env["PATH_INFO"]
      @minimal_env = {
        "PATH_INFO" => @path,
        "REMOTE_ADDR" => @remote_ip,
        "HTTP_SEC_WEBSOCKET_PROTOCOL" => @protocol
      }.freeze
      @env = nil
      @env_stripped = true
    end

    def internal_channel_name
      return nil if @identifiers.empty?
      parts = @identifiers.values.filter_map do |val|
        next if val.nil?
        val.respond_to?(:to_gid_param) ? val.to_gid_param : val.to_s
      end
      return nil if parts.empty?
      "action_cable/#{parts.sort.join(':')}"
    end

    def subscribe_internal_channel!
      return if @internal_channel_subscribed
      stream = internal_channel_name
      return unless stream
      @internal_channel_subscribed = true
      @engine.subscribe_internal_channel(self, stream)
    end

    def transmit(cable_message)
      return if closed?
      json = cable_message.is_a?(String) ? cable_message : JSON.generate(cable_message)
      @engine.send_text(@conn_id, json)
    end

    def close(reason: nil, reconnect: true)
      already_closed = @state_mutex.synchronize do
        next true if @closed
        @closed = true
        @pre_auth_buffer = nil
        false
      end
      return if already_closed
      if reason
        json = JSON.generate(type: "disconnect", reason: reason, reconnect: reconnect)
        @engine.send_text(@conn_id, json)
      end
      @engine.close_conn(@conn_id, 1001, reason.to_s)
    end

    def closed?
      @state_mutex.synchronize { @closed }
    end

    def mark_closed!
      @state_mutex.synchronize do
        @closed = true
        @closing_early = true
        @pre_auth_buffer = nil
        @pre_auth_bytes = 0
      end
    end

    def all_identifiers_ractor_shareable?
      @identifiers.each_value do |v|
        unless v.nil? || v.is_a?(Integer) || v.is_a?(Float) || v.is_a?(String) || v.is_a?(Symbol) || v == true || v == false
          return false
        end
      end
      true
    end

    def all_channels_hibernated?
      @state_mutex.synchronize { @pinned_channels.empty? }
    end

    # Build a live Ruby connection object (e.g. ApplicationCable::Connection) for
    # running connect/disconnect or channel callbacks.
    def materialize_connection(server: nil)
      if defined?(ActionCable::Connection::Base) && @connection_class < ActionCable::Connection::Base
        conn = @connection_class.allocate
        conn.instance_variable_set(:@server, server)
        conn.instance_variable_set(:@env, env)
        req = if defined?(ActionDispatch::Request) && env
                req_env = (defined?(Rails.application) && Rails.application) ? Rails.application.env_config.merge(env) : env
                ActionDispatch::Request.new(req_env)
              end
        conn.instance_variable_set(:@request, req) if req
        conn.instance_variable_set(:@coder, ActiveSupport::JSON) if defined?(ActiveSupport::JSON)
        conn.instance_variable_set(:@protocol, @protocol)
        conn.instance_variable_set(:@coax_record, self)
        logger = (server && server.respond_to?(:config) && server.config.logger) ||
                 Coax.configuration.logger ||
                 (defined?(Logger) ? Logger.new(IO::NULL) : nil)
        conn.instance_variable_set(:@logger, logger)
        conn.instance_variable_set(:@subscriptions, SubscriptionsFacade.new)
        conn.instance_variable_set(:@socket, SocketFacade.new(self, env: env, request: req, protocol: @protocol, logger: logger))
        @identifiers.each do |k, v|
          conn.instance_variable_set(:"@#{k}", v)
        end
        conn
      else
        # Standalone / non-Rails connection class (used in unit tests & lightweight apps)
        conn = @connection_class.new(self)
        @identifiers.each do |k, v|
          conn.instance_variable_set(:"@#{k}", v)
        end
        conn
      end
    end

    def capture_identifiers_from!(conn)
      id_names =
        if @connection_class.respond_to?(:identifiers)
          @connection_class.identifiers
        else
          []
        end
      id_names.each do |name|
        if conn.respond_to?(name)
          val = conn.public_send(name)
          @identifiers[name] = val unless val.nil?
        else
          ivar = :"@#{name}"
          if conn.instance_variable_defined?(ivar)
            @identifiers[name] = conn.instance_variable_get(ivar)
          end
        end
      end
    end

    def normalize_limit(val, default)
      return Float::INFINITY if val == Float::INFINITY || (val.respond_to?(:infinite?) && val.infinite? == 1)
      n = val.to_i
      n > 0 ? n : default
    end
  end
end
