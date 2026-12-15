# frozen_string_literal: true

require "json"

module Coax
  # Lightweight connection facade used inside Ractor workers for `ractor_safe!` channels.
  # Exposes `identified_by` values and calls the shared frozen C Reactor directly.
  class RactorConnectionProxy
    attr_reader :conn_id, :identifiers

    def initialize(conn_id, reactor, identifiers)
      @conn_id = conn_id
      @reactor = reactor
      @identifiers = identifiers || {}
    end

    def logger
      nil
    end

    def transmit(cable_message)
      json = cable_message.is_a?(String) ? cable_message : JSON.generate(cable_message)
      @reactor.send_text(@conn_id, json)
    end

    def close(reason: nil, reconnect: true)
      if reason
        transmit(type: "disconnect", reason: reason, reconnect: reconnect)
      end
      @reactor.close_conn(@conn_id, 1001, reason.to_s)
    end

    def method_missing(name, *args)
      if args.empty? && @identifiers.key?(name)
        @identifiers[name]
      elsif args.empty? && @identifiers.key?(name.to_s)
        @identifiers[name.to_s]
      else
        super
      end
    end

    def respond_to_missing?(name, include_private = false)
      @identifiers.key?(name) || @identifiers.key?(name.to_s) || super
    end
  end

  # Opt-in parallel Ruby 4+ Ractor worker pool using `Ractor::Port` and a single
  # shared frozen C11 Coax::Native::Reactor.
  # Shards by `conn_id % size` to preserve strict FIFO ordering per client while running
  # CPU-bound `ractor_safe!` channel actions across CPU cores without GVL contention.
  class RactorPool
    attr_reader :size

    def initialize(reactor, size:)
      @reactor = Ractor.make_shareable(reactor)
      @size = size
      @ractors = []
      @inboxes = []
      @running = false
    end

    def start
      return self if @running
      @running = true

      ready_port = Ractor::Port.new
      @size.times do |idx|
        ractor = Ractor.new(@reactor, ready_port, idx, name: "coax-ractor-#{idx}") do |shared_reactor, rp, _worker_idx|
          inbox = Ractor::Port.new
          rp.send(inbox)

          class_cache = {}
          loop do
            job = inbox.receive
            break if job == :shutdown

            conn_id, class_name, identifier, data_json, identifiers, action = job
            begin
              klass = (class_cache[class_name] ||= Object.const_get(class_name))
              params = JSON.parse(identifier)
              data = JSON.parse(data_json)
              next unless data.is_a?(Hash) && action.is_a?(String) && !action.empty?

              conn_proxy = Coax::RactorConnectionProxy.new(conn_id, shared_reactor, identifiers)
              channel = klass.allocate
              channel.instance_variable_set(:@connection, conn_proxy)
              channel.instance_variable_set(:@identifier, identifier)
              channel.instance_variable_set(:@params, params)
              channel.instance_variable_set(:@coax_reactor, shared_reactor)
              channel.instance_variable_set(:@coax_conn_id, conn_id)

              if channel.respond_to?(action)
                method_obj = channel.method(action)
                method_obj.arity == 0 ? channel.public_send(action) : channel.public_send(action, data)
              end
            rescue StandardError => e
              warn "[coax-ractor-diag] #{e.class}: #{e.message}"
              nil
            end
          end
          :stopped
        end
        @ractors << ractor
        @inboxes << ready_port.receive
      end
      self
    end

    def dispatch(conn_id, class_name, identifier, data_json, identifiers, action)
      return false unless @running && !@inboxes.empty?
      target = @inboxes[conn_id % @inboxes.size]
      safe_ids = {}
      identifiers.each do |k, v|
        safe_ids[k] = v if v.nil? || v.is_a?(Integer) || v.is_a?(Float) || v.is_a?(String) || v.is_a?(Symbol) || v == true || v == false
      end
      target.send([conn_id, class_name, identifier, data_json, safe_ids, action])
      true
    end

    def stop
      return unless @running
      @running = false
      @inboxes.each do |port|
        port.send(:shutdown) rescue nil
      end
      @ractors.each do |r|
        r.join rescue nil
      end
      @ractors.clear
      @inboxes.clear
    end
  end
end
