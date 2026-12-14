# frozen_string_literal: true

module Coax
  class Railtie < ::Rails::Railtie
    config.coax = Coax.configuration

    Coax.install! if defined?(ActionCable::Channel::Base)

    initializer "coax.install_action_cable_hooks" do
      ActiveSupport.on_load(:action_cable) do
        Coax.install!
      end
    end

    initializer "coax.auto_configure", after: :load_config_initializers do |app|
      ActiveSupport.on_load(:action_cable) do
        cable_cfg = ActionCable.server.config if defined?(ActionCable) && ActionCable.respond_to?(:server)
        Coax.configuration.auto_configure!(rails_config: app.config, cable_config: cable_cfg)

        if Coax.configuration.low_nofile_warning? && Coax.configuration.logger
          Coax.configuration.logger.warn(
            "[Coax] Process RLIMIT_NOFILE is #{Coax.configuration.detected_nofile_limit}; " \
            "raise `ulimit -n` (e.g. 65536+) to support tens of thousands of WebSocket clients."
          )
        end
      end
    end

    initializer "coax.ractorize_hook" do
      ActiveSupport.on_load(:before_ractorize) do |app|
        cable_cfg = ActionCable.server.config if defined?(ActionCable) && ActionCable.respond_to?(:server)
        Coax.configuration.auto_configure!(rails_config: app.config, cable_config: cable_cfg, ractorize: true)
        Coax.engines.each do |eng|
          Ractor.make_shareable(eng.reactor) if defined?(Ractor)
        end
      end
    end

    initializer "coax.install_shutdown_drain" do
      at_exit do
        Coax.shutdown!(drain: true)
      end
    end
  end
end
