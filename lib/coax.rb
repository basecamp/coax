# frozen_string_literal: true

require_relative "coax/version"
require_relative "coax/configuration"
require_relative "coax/engine"
require_relative "coax/server_ext"

module Coax
  @configuration = Configuration.new
  @engines = []
  @engines_mutex = Mutex.new
  @installed = false

  class << self
    attr_reader :configuration

    def configure
      yield @configuration
    end

    def auto_configure!(**kwargs)
      @configuration.auto_configure!(**kwargs)
    end

    def install!
      return if @installed
      if defined?(ActionCable::Server::Base)
        ActionCable::Server::Base.prepend(Coax::ServerExtensions)
      end
      if defined?(ActionCable::Connection::Base)
        ActionCable::Connection::Base.prepend(Coax::ConnectionExtensions)
      end
      if defined?(ActionCable::Channel::Base)
        ActionCable::Channel::Base.prepend(Coax::ChannelExtensions)
      end
      @installed = true
    end

    def register_engine(engine)
      @engines_mutex.synchronize { @engines << engine unless @engines.include?(engine) }
    end

    def engines
      @engines_mutex.synchronize { @engines.dup }
    end

    def stats
      eng = engines.first
      return {} unless eng
      eng.stats
    end

    def broadcast_raw(stream, pre_encoded_json)
      engines.each { |e| e.broadcast_raw(stream.to_s, pre_encoded_json) }
    end

    def drain!(timeout: @configuration.drain_timeout)
      engines.each { |e| e.drain!(timeout: timeout) }
    end

    def shutdown!(drain: false)
      engines.each do |e|
        e.stop(drain_timeout: drain ? @configuration.drain_timeout : 0)
      end
      @engines_mutex.synchronize { @engines.clear }
    end
  end
end

require_relative "coax/railtie" if defined?(Rails::Railtie)
