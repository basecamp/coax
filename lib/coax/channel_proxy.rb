# frozen_string_literal: true

require "json"

module Coax
  # Manages ActionCable Channel lifecycle with Tier 2 automatic stateless channel
  # hibernation and transparent lazy rehydration.
  class ChannelRuntime
    MAX_IDENTIFIER_BYTES = 4_096
    MAX_STREAM_BYTES = 4_096

    # Standard internal ActionCable::Channel::Base ivars that do not represent user state
    INTERNAL_IVARS = %i[
      @connection
      @identifier
      @params
      @streams
      @logger
      @unsubscribed
      @reject_subscription
      @subscription_confirmation_sent
      @subscription_rejected
      @defer_subscription_confirmation
      @defer_subscription_confirmation_counter
      @coax_engine
      @coax_reactor
      @coax_conn_id
      @coax_pinned
      @coax_stream_callbacks
      @coax_has_periodically
    ].freeze

    def initialize(engine, config)
      @engine = engine
      @config = config
    end

    def subscribe(record, identifier_str, server: nil, &before_subscribe)
      return reject_subscription(record, identifier_str) unless identifier_str.is_a?(String) &&
                                                                !identifier_str.empty? &&
                                                                identifier_str.bytesize <= MAX_IDENTIFIER_BYTES

      params = parse_identifier(identifier_str)
      return reject_subscription(record, identifier_str) unless params.is_a?(Hash) && params["channel"].is_a?(String)

      channel_class = resolve_channel_class(params["channel"])
      return reject_subscription(record, identifier_str) unless channel_class

      return :already_subscribed if record.subscribed?(identifier_str)

      raw_limit = @config.max_subscriptions_per_connection
      limit = (raw_limit.is_a?(Numeric) && raw_limit.finite?) ? raw_limit.to_i : 0
      if limit > 0 && record.subscription_limit_reached?(identifier_str, limit)
        logger = @config.logger
        logger.warn("[Coax] Subscription limit (#{limit}) reached for connection #{record.conn_id}") if logger && logger.respond_to?(:warn)
        return reject_subscription(record, identifier_str)
      end

      if before_subscribe && !before_subscribe.call
        return reject_subscription(record, identifier_str)
      end

      conn_obj = record.materialize_connection(server: server)
      channel = instantiate_channel(channel_class, conn_obj, identifier_str, params, record.conn_id)

      rejected = false
      raised = false
      unauthorized = false
      begin
        if channel.respond_to?(:subscribe_to_channel)
          channel.subscribe_to_channel
          rejected = channel.respond_to?(:subscription_rejected?) && channel.subscription_rejected?
        else
          channel.subscribed if channel.respond_to?(:subscribed)
          rejected = channel.instance_variable_get(:@subscription_rejected) == true
        end
      rescue StandardError => e
        if defined?(ActionCable::Connection::Authorization::UnauthorizedError) &&
           e.is_a?(ActionCable::Connection::Authorization::UnauthorizedError)
          unauthorized = true
        end
        rejected = true
        raised = true
      end

      if unauthorized
        @engine.unsubscribe_identifier(record.conn_id, identifier_str)
        record.untrack_identifier_streams(identifier_str)
        record.close(reason: "unauthorized", reconnect: false)
        return :unauthorized
      end

      if rejected
        @engine.unsubscribe_identifier(record.conn_id, identifier_str)
        record.untrack_identifier_streams(identifier_str)
        if raised || !(channel.respond_to?(:subscribe_to_channel) && channel.instance_variable_get(:@reject_subscription))
          reject_subscription(record, identifier_str)
        end
        return :rejected
      end

      # Tier 2: Check if this channel can be hibernated (dehydrated into C!)
      mode = record.register_channel!(
        identifier_str,
        hibernatable: hibernatable?(channel),
        channel_class: channel_class,
        channel: channel
      )
      if mode == :closed
        @engine.unsubscribe_identifier(record.conn_id, identifier_str)
        record.untrack_identifier_streams(identifier_str)
        invoke_unsubscribed(channel)
        return :closed
      end

      # Send ActionCable confirm_subscription unless already sent
      unless channel.instance_variable_get(:@subscription_confirmation_sent)
        record.transmit(identifier: identifier_str, type: "confirm_subscription")
      end

      mode
    end

    def unsubscribe(record, identifier_str, server: nil)
      kind, target = record.unregister_channel!(identifier_str)
      return :none if kind == :none

      @engine.unsubscribe_identifier(record.conn_id, identifier_str)

      if kind == :pinned
        invoke_unsubscribed(target)
      elsif kind == :hibernated
        # Only rehydrate Ruby Channel if it actually overrides `unsubscribed`!
        if overrides_unsubscribed?(target)
          params = parse_identifier(identifier_str) || {}
          conn_obj = record.materialize_connection(server: server)
          channel = instantiate_channel(target, conn_obj, identifier_str, params, record.conn_id)
          invoke_unsubscribed(channel)
        end
      end
      kind
    end

    def perform_message(record, identifier_str, data_str, server: nil)
      data = JSON.parse(data_str)
      return unless data.is_a?(Hash)

      kind, target = record.lookup_channel(identifier_str)
      if kind == :pinned
        dispatch_action(target, data)
      elsif kind == :hibernated
        # Transparent lazy rehydration!
        params = parse_identifier(identifier_str) || {}
        conn_obj = record.materialize_connection(server: server)
        channel = instantiate_channel(target, conn_obj, identifier_str, params, record.conn_id)
        dispatch_action(channel, data)
        # If the action introduced custom instance state, promote to pinned; otherwise stay hibernated!
        unless hibernatable?(channel)
          record.promote_to_pinned!(identifier_str, channel)
        end
      end
    rescue JSON::ParserError
      nil
    rescue StandardError => e
      if defined?(ActionCable::Connection::Authorization::UnauthorizedError) &&
         e.is_a?(ActionCable::Connection::Authorization::UnauthorizedError)
        record.close(reason: "unauthorized", reconnect: false)
        return nil
      end
      logger = @config.logger
      logger.warn("[Coax] Channel action error (#{identifier_str}): #{e.class}: #{e.message}") if logger && logger.respond_to?(:warn)
      nil
    end

    def teardown_connection(record, server: nil)
      pinned_list, hib_map = record.drain_channels!
      pinned_list.each { |ch| invoke_unsubscribed(ch) }

      hib_map.each do |ident, klass|
        next unless overrides_unsubscribed?(klass)
        params = parse_identifier(ident) || {}
        conn_obj = record.materialize_connection(server: server)
        channel = instantiate_channel(klass, conn_obj, ident, params, record.conn_id)
        invoke_unsubscribed(channel)
      end

      [hib_map.size, pinned_list.size]
    end

    def hibernatable?(channel)
      return false unless @config.hibernation
      klass = channel.class
      if klass.respond_to?(:coax_pinned_channel?)
        explicit = klass.coax_pinned_channel?
        return !explicit unless explicit.nil?
      end
      return false if channel.instance_variable_get(:@coax_pinned)
      return false if channel.instance_variable_get(:@coax_has_periodically)

      # Check for any user-defined instance variables beyond ActionCable internals
      user_ivars = channel.instance_variables - INTERNAL_IVARS
      user_ivars.empty?
    end

    private

    def parse_identifier(str)
      parsed = JSON.parse(str)
      parsed.is_a?(Hash) && parsed.respond_to?(:with_indifferent_access) ? parsed.with_indifferent_access : parsed
    rescue JSON::ParserError
      nil
    end

    def resolve_channel_class(name)
      return nil unless name.is_a?(String) && !name.empty?
      return nil unless name.match?(/\A[A-Z][A-Za-z0-9_]*(?:::[A-Z][A-Za-z0-9_]*)*\z/)

      klass = Object.const_get(name)
      return nil unless klass.is_a?(Class)

      valid = (defined?(ActionCable::Channel::Base) && klass < ActionCable::Channel::Base) ||
              (klass < Coax::ChannelBase)
      valid ? klass : nil
    rescue NameError
      nil
    end

    def instantiate_channel(channel_class, conn_obj, identifier_str, params, conn_id)
      channel = channel_class.new(conn_obj, identifier_str, params)
      channel.instance_variable_set(:@coax_engine, @engine)
      channel.instance_variable_set(:@coax_conn_id, conn_id)
      channel.instance_variable_set(:@coax_pinned, false)
      channel
    end

    def reject_subscription(record, identifier_str)
      record.transmit(identifier: identifier_str, type: "reject_subscription")
      :rejected
    end

    def dispatch_action(channel, data)
      if channel.respond_to?(:perform_action)
        channel.perform_action(data)
      else
        action = data["action"] || "receive"
        return unless action.is_a?(String) && channel.class.coax_processable_action?(action)
        m = channel.method(action)
        m.arity == 0 ? channel.public_send(action) : channel.public_send(action, data)
      end
    end

    def invoke_unsubscribed(channel)
      return if channel.instance_variable_get(:@_coax_unsubscribing)
      channel.instance_variable_set(:@_coax_unsubscribing, true)
      if channel.respond_to?(:unsubscribe_from_channel)
        channel.unsubscribe_from_channel
      elsif channel.respond_to?(:unsubscribed)
        channel.unsubscribed
      end
    rescue StandardError
      nil
    end

    def overrides_unsubscribed?(klass)
      if klass.respond_to?(:_unsubscribe_callbacks) && !klass._unsubscribe_callbacks.empty?
        return true
      end
      return false unless klass.method_defined?(:unsubscribed)
      owner = klass.instance_method(:unsubscribed).owner
      return false if defined?(ActionCable::Channel::Base) && owner == ActionCable::Channel::Base
      return false if defined?(Coax::ChannelBase) && owner == Coax::ChannelBase
      true
    end
  end

  # Mixin prepended onto ActionCable::Channel::Base (and included in standalone Coax::ChannelBase)
  # so `stream_from`, `stream_for`, `stop_all_streams`, `transmit`, `reject` route through C!
  module ChannelExtensions
    module ClassMethods
      def pin_channel!(val = true)
        @coax_pinned_channel = val
      end

      def coax_pinned_channel?
        defined?(@coax_pinned_channel) ? @coax_pinned_channel : nil
      end

      def ractor_safe!(val = true)
        @coax_ractor_safe = val
      end

      def coax_ractor_safe?
        defined?(@coax_ractor_safe) ? @coax_ractor_safe : nil
      end

      def coax_processable_action?(action)
        return false unless action.is_a?(String) && !action.empty?
        if respond_to?(:action_methods)
          action_methods.include?(action)
        else
          allowed = public_instance_methods(true) - Coax::ChannelBase.public_instance_methods(true)
          allowed << :receive if public_method_defined?(:receive)
          allowed.include?(action.to_sym)
        end
      end
    end

    def self.prepended(base)
      base.extend(ClassMethods)
    end

    def self.included(base)
      base.extend(ClassMethods)
    end

    def stream_from(broadcasting, callback = nil, coder: nil, &block)
      if defined?(::Ractor) && ::Ractor.current != ::Ractor.main
        raise RuntimeError, "stream_from cannot be called inside a Ractor worker"
      end
      target = instance_variable_get(:@coax_engine) || instance_variable_get(:@coax_reactor)
      conn_id = instance_variable_get(:@coax_conn_id)
      return super unless target && conn_id

      stream_name = broadcasting.to_s
      if stream_name.empty? || stream_name.bytesize > ChannelRuntime::MAX_STREAM_BYTES
        raise ArgumentError, "Stream name exceeds maximum length (#{ChannelRuntime::MAX_STREAM_BYTES} bytes)"
      end

      rec = @connection&.instance_variable_get(:@coax_record)
      if rec && !rec.track_stream_subscription(stream_name, @identifier)
        reject
        return
      end

      cb = callback || block
      default_coder = coder.nil? || (defined?(ActiveSupport::JSON) && coder == ActiveSupport::JSON)
      if cb.nil? && default_coder
        # Fast path: pure native C pub/sub (hibernatable, zero-copy fan-out!)
        target.subscribe(conn_id, stream_name, @identifier)
      else
        # Custom Ruby callback or coder: pin channel in Ruby for 100% compatibility
        @coax_pinned = true
        unless target.subscribe_pinned(conn_id, stream_name, @identifier, cb, coder)
          rec&.untrack_stream_subscription(stream_name, @identifier)
          reject
        end
      end
    end

    def stream_for(model, callback = nil, coder: nil, &block)
      target = instance_variable_get(:@coax_engine) || instance_variable_get(:@coax_reactor)
      conn_id = instance_variable_get(:@coax_conn_id)
      return super unless target && conn_id

      broadcasting =
        if self.class.respond_to?(:broadcasting_for)
          self.class.broadcasting_for(model)
        else
          "#{self.class.name}:#{model}"
        end
      stream_from(broadcasting, callback, coder: coder, &block)
    end

    def stop_stream_from(broadcasting)
      if defined?(::Ractor) && ::Ractor.current != ::Ractor.main
        raise RuntimeError, "stop_stream_from cannot be called inside a Ractor worker"
      end
      target = instance_variable_get(:@coax_engine) || instance_variable_get(:@coax_reactor)
      conn_id = instance_variable_get(:@coax_conn_id)
      return super unless target && conn_id

      rec = @connection&.instance_variable_get(:@coax_record)
      rec&.untrack_stream_subscription(broadcasting.to_s, @identifier)
      target.unsubscribe(conn_id, broadcasting.to_s, @identifier)
    end

    def stop_all_streams
      if defined?(::Ractor) && ::Ractor.current != ::Ractor.main
        raise RuntimeError, "stop_all_streams cannot be called inside a Ractor worker"
      end
      target = instance_variable_get(:@coax_engine) || instance_variable_get(:@coax_reactor)
      conn_id = instance_variable_get(:@coax_conn_id)
      return super unless target && conn_id

      rec = @connection&.instance_variable_get(:@coax_record)
      rec&.untrack_identifier_streams(@identifier)
      target.unsubscribe_identifier(conn_id, @identifier)
    end

    def transmit(data = nil, via: nil, **kwargs)
      payload = data.nil? ? kwargs : data
      target = instance_variable_get(:@coax_engine) || instance_variable_get(:@coax_reactor)
      conn_id = instance_variable_get(:@coax_conn_id)
      return super(payload, via: via) unless target && conn_id

      main_ractor = !defined?(::Ractor) || ::Ractor.current == ::Ractor.main
      if main_ractor && defined?(ActiveSupport::Notifications) && ActiveSupport::Notifications.notifier.listening?("transmit.action_cable")
        event_payload = { channel_class: self.class.name, data: payload, via: via }
        ActiveSupport::Notifications.instrument("transmit.action_cable", event_payload) do
          target.send_text(conn_id, JSON.generate(identifier: @identifier, message: payload))
        end
      else
        target.send_text(conn_id, JSON.generate(identifier: @identifier, message: payload))
      end
    end

    def reject
      if defined?(ActionCable::Channel::Base) && is_a?(ActionCable::Channel::Base)
        super
      else
        @subscription_rejected = true
      end
    end

    def subscription_rejected?
      if defined?(ActionCable::Channel::Base) && is_a?(ActionCable::Channel::Base)
        super
      else
        @subscription_rejected == true
      end
    end
  end

  # Lightweight standalone base class for non-Rails apps and unit tests
  class ChannelBase
    include ChannelExtensions

    attr_reader :connection, :identifier, :params

    def initialize(connection, identifier, params = {})
      @connection = connection
      @identifier = identifier
      @params = params
    end

    def subscribed; end
    def unsubscribed; end
  end

  # Lightweight standalone connection base class for non-Rails apps and unit tests
  class ConnectionBase
    class << self
      def identified_by(*ids)
        @identifiers = (@identifiers || []) + ids.map(&:to_sym)
        ids.each { |id| attr_accessor id }
      end

      def identifiers
        @identifiers || []
      end

      def retain_env!
        @coax_retain_env = true
      end

      def coax_retain_env?
        @coax_retain_env == true
      end
    end

    attr_reader :coax_record

    def initialize(record)
      @coax_record = record
    end

    def env
      @coax_record.env
    end

    def connect; end
    def disconnect; end

    def reject_unauthorized_connection
      throw :coax_rejected
    end
  end
end
