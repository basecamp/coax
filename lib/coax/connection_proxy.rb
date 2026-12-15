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
  # (`connection.subscriptions.remove_subscription(self)`) succeeds cleanly.
  class SubscriptionsFacade
    def remove_subscription(_channel); end
    def unsubscribe_from_all; end
  end

  # Lightweight connection record implementing ActionCable::Connection::Base semantics
  # with Tier 1 automatic Rack `env` stripping after `connect` finishes.
  class ConnectionRecord
    MAX_PRE_AUTH_BUFFER = 64

    attr_reader :conn_id, :connection_class, :identifiers, :protocol, :server
    attr_reader :pinned_channels, :hibernated_identifiers
    attr_accessor :env_stripped, :beat_connection

    def initialize(conn_id:, engine:, connection_class:, env:, protocol:, server: nil, max_pre_auth_messages: MAX_PRE_AUTH_BUFFER, state_mutex: nil)
      @conn_id = conn_id
      @engine = engine
      @connection_class = connection_class
      @protocol = protocol
      @server = server
      @env = env
      @identifiers = {}
      @pinned_channels = {}       # identifier_str => channel instance (stateful/custom callback)
      @hibernated_identifiers = {} # identifier_str => channel_class (dehydrated!)
      @env_stripped = false
      @beat_connection = nil
      @state_mutex = state_mutex || Mutex.new
      @connected = false
      @closed = false
      @max_pre_auth_messages = max_pre_auth_messages.to_i > 0 ? max_pre_auth_messages.to_i : MAX_PRE_AUTH_BUFFER
      @pre_auth_buffer = []
    end

    def connected?
      @state_mutex.synchronize { @connected }
    end

    # Buffer frames that arrive before Connection#connect finishes authorization.
    # Returns :ready, :buffered, :overflow, or :closed.
    def gate_incoming_message(raw_json)
      @state_mutex.synchronize do
        return :closed if @closed
        return :ready if @connected
        if @pre_auth_buffer.size >= @max_pre_auth_messages
          return :overflow
        end
        @pre_auth_buffer << raw_json
        :buffered
      end
    end

    # Marks connection authenticated after connect succeeds and returns any buffered frames.
    def mark_connected!
      @state_mutex.synchronize do
        return [] if @closed
        @connected = true
        buf = @pre_auth_buffer
        @pre_auth_buffer = nil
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

    def transmit(cable_message)
      return if @closed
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
        @pre_auth_buffer = nil
      end
    end

    def all_channels_hibernated?
      @pinned_channels.empty?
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
        ivar = :"@#{name}"
        if conn.instance_variable_defined?(ivar)
          @identifiers[name] = conn.instance_variable_get(ivar)
        end
      end
    end
  end
end
