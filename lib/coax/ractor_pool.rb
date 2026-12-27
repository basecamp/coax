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

    def initialize(reactor, size:, on_complete: nil)
      @reactor = Ractor.make_shareable(reactor)
      @size = size
      @on_complete = on_complete
      @ractors = []
      @inboxes = []
      @ack_port = nil
      @ack_thread = nil
      @in_flight_mutex = Mutex.new
      @in_flight = {}
      @sync_ports = []
      @running = false
    end

    def start
      return self if @running
      @running = true

      @ack_port = Ractor::Port.new
      @ack_thread = Thread.new(@ack_port) do |ap|
        Thread.current.name = "coax-ractor-ack"
        loop do
          msg = ap.receive
          break if msg == :shutdown
          next unless msg.is_a?(Array) && msg[0] == :done
          _, conn_id, bytes = msg
          @in_flight_mutex.synchronize do
            rem = @in_flight.fetch(conn_id, 0) - 1
            if rem > 0
              @in_flight[conn_id] = rem
            else
              @in_flight.delete(conn_id)
            end
          end
          @on_complete&.call(conn_id, bytes) rescue nil
        end
      end

      ready_port = Ractor::Port.new
      @size.times do |idx|
        ractor = Ractor.new(@reactor, ready_port, @ack_port, idx, name: "coax-ractor-#{idx}") do |shared_reactor, rp, ap, _worker_idx|
          inbox = Ractor::Port.new
          rp.send(inbox)

          class_cache = {}
          loop do
            job = inbox.receive
            break if job == :shutdown

            if job.is_a?(Array) && job[0] == :sync
              job[1].send(:ok) rescue nil
              next
            end

            conn_id, class_name, identifier, data_json, identifiers, action, bytes = job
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
            rescue StandardError
              nil
            ensure
              ap.send([:done, conn_id, bytes]) rescue nil
            end
          end
          :stopped
        end
        inbox = ready_port.receive
        @ractors << ractor
        @inboxes << inbox
      end
      self
    end

    def dispatch(conn_id, class_name, identifier, data_json, identifiers, action, bytes: 0, channel_class: nil)
      return false unless @running && !@inboxes.empty?
      klass = channel_class || (Object.const_get(class_name) rescue nil)
      return false unless klass && klass.respond_to?(:coax_processable_action?) && klass.coax_processable_action?(action)
      target = @inboxes[conn_id % @inboxes.size]
      safe_ids = {}
      identifiers.each do |k, v|
        safe_ids[k] = v if v.nil? || v.is_a?(Integer) || v.is_a?(Float) || v.is_a?(String) || v.is_a?(Symbol) || v == true || v == false
      end
      @in_flight_mutex.synchronize do
        @in_flight[conn_id] = @in_flight.fetch(conn_id, 0) + 1
      end
      begin
        target.send([conn_id, class_name, identifier, data_json, safe_ids, action, bytes])
      rescue StandardError
        @in_flight_mutex.synchronize do
          rem = @in_flight.fetch(conn_id, 0) - 1
          rem > 0 ? (@in_flight[conn_id] = rem) : @in_flight.delete(conn_id)
        end
        return false
      end
      true
    end

    # Drain any in-flight Ractor actions for `conn_id` before unsubscribe/close so actions
    # never run after lifecycle teardown. Zero overhead when no Ractor jobs are in flight.
    def sync_connection!(conn_id)
      reply = nil
      target = nil
      @in_flight_mutex.synchronize do
        return unless @running && !@inboxes.empty?
        return if @in_flight.fetch(conn_id, 0) <= 0
        reply = Ractor::Port.new
        @sync_ports << reply
        target = @inboxes[conn_id % @inboxes.size]
      end
      begin
        target.send([:sync, reply])
        reply.receive
      rescue StandardError
        nil
      ensure
        @in_flight_mutex.synchronize { @sync_ports.delete(reply) }
      end
    end

    def stop(timeout: 2.0)
      @in_flight_mutex.synchronize do
        return unless @running
        @running = false
      end
      @inboxes.each do |port|
        port.send(:shutdown) rescue nil
      end
      joiner = Thread.new do
        @ractors.each { |r| r.join rescue nil }
      end
      joiner.join(timeout)
      # Only wake remaining sync waiters after Ractors finish (or hit join timeout)
      pending_ports = @in_flight_mutex.synchronize do
        ports = @sync_ports.dup
        @sync_ports.clear
        ports
      end
      pending_ports.each { |p| p.send(:ok) rescue nil }
      @ack_port&.send(:shutdown) rescue nil
      @ack_thread&.join(1.0)
      @ack_thread = nil
      @ack_port = nil
      @in_flight_mutex.synchronize { @in_flight.clear }
      @ractors.clear
      @inboxes.clear
    end
  end
end
