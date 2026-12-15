# frozen_string_literal: true

require "json"

module Coax
  # Manages ActionCable Channel lifecycle with Tier 2 automatic stateless channel
  # hibernation and transparent lazy rehydration.
  class ChannelRuntime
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

    def subscribe(record, identifier_str, server: nil)
      params = parse_identifier(identifier_str)
      return reject_subscription(record, identifier_str) unless params.is_a?(Hash) && params["channel"]

      limit = @config.max_subscriptions_per_connection.to_i
      if limit > 0
        already_sub = record.hibernated_identifiers.key?(identifier_str) || record.pinned_channels.key?(identifier_str)
        current_subs = record.hibernated_identifiers.size + record.pinned_channels.size
        if !already_sub && current_subs >= limit
          logger = @config.logger
          logger.warn("[Coax] Subscription limit (#{limit}) reached for connection #{record.conn_id}") if logger && logger.respond_to?(:warn)
          return reject_subscription(record, identifier_str)
        end
      end

      channel_class = resolve_channel_class(params["channel"])
      return reject_subscription(record, identifier_str) unless channel_class

      conn_obj = record.materialize_connection(server: server)
      channel = instantiate_channel(channel_class, conn_obj, identifier_str, params, record.conn_id)

      rejected = false
      raised = false
      begin
        if channel.respond_to?(:subscribe_to_channel)
          channel.subscribe_to_channel
          rejected = channel.respond_to?(:subscription_rejected?) && channel.subscription_rejected?
        else
          channel.subscribed if channel.respond_to?(:subscribed)
          rejected = channel.instance_variable_get(:@subscription_rejected) == true
        end
      rescue StandardError
        rejected = true
        raised = true
      end

      if rejected
        @engine.unsubscribe_identifier(record.conn_id, identifier_str)
        if raised || !(channel.respond_to?(:subscribe_to_channel) && channel.instance_variable_get(:@reject_subscription))
          reject_subscription(record, identifier_str)
        end
        return :rejected
      end

      # Send ActionCable confirm_subscription unless already sent
      unless channel.instance_variable_get(:@subscription_confirmation_sent)
        record.transmit(identifier: identifier_str, type: "confirm_subscription")
      end

      # Tier 2: Check if this channel can be hibernated (dehydrated into C!)
      if hibernatable?(channel)
        record.hibernated_identifiers[identifier_str] = channel_class
        record.pinned_channels.delete(identifier_str)
        :hibernated
      else
        record.pinned_channels[identifier_str] = channel
        record.hibernated_identifiers.delete(identifier_str)
        :pinned
      end
    end

    def unsubscribe(record, identifier_str, server: nil)
      @engine.unsubscribe_identifier(record.conn_id, identifier_str)

      if (pinned = record.pinned_channels.delete(identifier_str))
        invoke_unsubscribed(pinned)
      elsif (klass = record.hibernated_identifiers.delete(identifier_str))
        # Only rehydrate Ruby Channel if it actually overrides `unsubscribed`!
        if overrides_unsubscribed?(klass)
          params = parse_identifier(identifier_str) || {}
          conn_obj = record.materialize_connection(server: server)
          channel = instantiate_channel(klass, conn_obj, identifier_str, params, record.conn_id)
          invoke_unsubscribed(channel)
        end
      end
    end

    def perform_message(record, identifier_str, data_str, server: nil)
      data = JSON.parse(data_str)
      return unless data.is_a?(Hash)

      if (pinned = record.pinned_channels[identifier_str])
        dispatch_action(pinned, data)
      elsif (klass = record.hibernated_identifiers[identifier_str])
        # Transparent lazy rehydration!
        params = parse_identifier(identifier_str) || {}
        conn_obj = record.materialize_connection(server: server)
        channel = instantiate_channel(klass, conn_obj, identifier_str, params, record.conn_id)
        dispatch_action(channel, data)
        # If the action introduced custom instance state, promote to pinned; otherwise stay hibernated!
        unless hibernatable?(channel)
          record.hibernated_identifiers.delete(identifier_str)
          record.pinned_channels[identifier_str] = channel
        end
      end
    rescue JSON::ParserError
      nil
    end

    def teardown_connection(record, server: nil)
      record.pinned_channels.each_value do |ch|
        invoke_unsubscribed(ch)
      end
      record.pinned_channels.clear

      record.hibernated_identifiers.each do |ident, klass|
        next unless overrides_unsubscribed?(klass)
        params = parse_identifier(ident) || {}
        conn_obj = record.materialize_connection(server: server)
        channel = instantiate_channel(klass, conn_obj, ident, params, record.conn_id)
        invoke_unsubscribed(channel)
      end
      record.hibernated_identifiers.clear
    end

    def hibernatable?(channel)
      return false unless @config.hibernation
      klass = channel.class
      if klass.respond_to?(:coax_hibernatable?)
        explicit = klass.coax_hibernatable?
        return explicit unless explicit.nil?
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
      def hibernatable(val = true)
        @coax_hibernatable = val
      end

      def pin_channel!
        @coax_hibernatable = false
      end

      def coax_hibernatable?
        defined?(@coax_hibernatable) ? @coax_hibernatable : nil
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
      target = instance_variable_get(:@coax_engine) || instance_variable_get(:@coax_reactor)
      conn_id = instance_variable_get(:@coax_conn_id)
      return super unless target && conn_id

      cb = callback || block
      default_coder = coder.nil? || (defined?(ActiveSupport::JSON) && coder == ActiveSupport::JSON)
      if cb.nil? && default_coder
        # Fast path: pure native C pub/sub (hibernatable, zero-copy fan-out!)
        target.subscribe(conn_id, broadcasting.to_s, @identifier)
      else
        # Custom Ruby callback or coder: pin channel in Ruby for 100% compatibility
        @coax_pinned = true
        target.subscribe_pinned(conn_id, broadcasting.to_s, @identifier, cb, coder)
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
      target = instance_variable_get(:@coax_engine) || instance_variable_get(:@coax_reactor)
      conn_id = instance_variable_get(:@coax_conn_id)
      return super unless target && conn_id

      target.unsubscribe(conn_id, broadcasting.to_s, @identifier)
    end

    def stop_all_streams
      target = instance_variable_get(:@coax_engine) || instance_variable_get(:@coax_reactor)
      conn_id = instance_variable_get(:@coax_conn_id)
      return super unless target && conn_id

      target.unsubscribe_identifier(conn_id, @identifier)
    end

    def transmit(data = nil, via: nil, **kwargs)
      payload = data.nil? ? kwargs : data
      target = instance_variable_get(:@coax_engine) || instance_variable_get(:@coax_reactor)
      conn_id = instance_variable_get(:@coax_conn_id)
      return super(payload, via: via) unless target && conn_id

      target.send_text(conn_id, JSON.generate(identifier: @identifier, message: payload))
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
