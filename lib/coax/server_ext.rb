# frozen_string_literal: true

module Coax
  # Drop-in ActionCable::Server::Base integration:
  #   - Intercepts WebSocket Rack upgrades and hands them directly to Coax::Engine
  #   - Routes `ActionCable.server.broadcast` through Coax's AdapterBridge (C fan-out)
  #   - Adds `retain_env!` DSL onto ActionCable::Connection::Base
  module ServerExtensions
    def call(env)
      if Coax.configuration.enabled && coax_websocket_upgrade?(env)
        engine = coax_engine
        return engine.handle_rack_upgrade(
          env,
          connection_class: config.connection_class.call,
          server: self
        )
      end
      super
    end

    def broadcast(broadcasting, message, coder: ActiveSupport::JSON)
      if Coax.configuration.enabled && !(coax_test_adapter? && @coax_engine.nil?)
        encoded = coder ? coder.encode(message) : message
        coax_engine.broadcast(broadcasting.to_s, encoded)
      else
        super
      end
    end

    def restart
      super
      @coax_engine.adapter_bridge.adapter = pubsub if @coax_engine && @coax_engine_pid == Process.pid
    end

    def coax_engine
      if @coax_engine && @coax_engine_pid != Process.pid
        @coax_engine = nil
      end
      @coax_engine ||= begin
        @coax_engine_pid = Process.pid
        eng = Coax::Engine.new(Coax.configuration, pubsub_adapter: pubsub)
        eng.start
        Coax.register_engine(eng)
        eng
      end
      @coax_engine.adapter_bridge.adapter = pubsub if @coax_engine.adapter_bridge.adapter != pubsub
      @coax_engine
    end

    private

    def coax_test_adapter?
      defined?(ActionCable::SubscriptionAdapter::Test) && pubsub.is_a?(ActionCable::SubscriptionAdapter::Test)
    end

    def coax_websocket_upgrade?(env)
      upgrade = env["HTTP_UPGRADE"]
      upgrade && upgrade.casecmp?("websocket") && env["rack.hijack"]
    end
  end

  module ConnectionExtensions
    module ClassMethods
      def retain_env!
        @coax_retain_env = true
      end

      def coax_retain_env?
        @coax_retain_env == true
      end
    end

    def self.prepended(base)
      base.extend(ClassMethods)
    end

    def transmit(cable_message)
      if (rec = instance_variable_get(:@coax_record))
        rec.transmit(cable_message)
      else
        super
      end
    end

    def close(reason: nil, reconnect: true)
      if (rec = instance_variable_get(:@coax_record))
        rec.close(reason: reason, reconnect: reconnect)
      else
        super
      end
    end

    # Native C reactor already sends the RFC 6455 ActionCable ping frame off-GVL.
    # Keep super-call in subclass `def beat; super; ...; end` as a fast no-op.
    def beat
      if instance_variable_get(:@coax_record)
        nil
      else
        super
      end
    end
  end
end
