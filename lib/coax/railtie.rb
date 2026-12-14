# frozen_string_literal: true

module Coax
  class Railtie < ::Rails::Railtie
    config.coax = Coax.configuration

    initializer "coax.install_action_cable_hooks" do
      ActiveSupport.on_load(:action_cable) do
        Coax.install!
      end
    end

    initializer "coax.install_shutdown_drain" do
      at_exit do
        Coax.shutdown!(drain: true)
      end
    end
  end
end
