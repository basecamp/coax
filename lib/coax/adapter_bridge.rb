# frozen_string_literal: true

require "json"

module Coax
  # Bridges any ActionCable::SubscriptionAdapter (async, redis, solid_cable, postgresql, custom)
  # to Coax's native C11 pub/sub fan-out table.
  #
  # For external adapters (redis, solid_cable, postgresql), Coax registers exactly ONE upstream
  # subscription per active stream name, and fans out incoming payloads in C across all local
  # subscribers using a single zero-copy WebSocket frame.
  class AdapterBridge
    def initialize(engine, pubsub_adapter = nil)
      @engine = engine
      @adapter = pubsub_adapter
      @mutex = Mutex.new
      @upstream_callbacks = {}
      @stream_shard_counts = {}
    end

    attr_reader :adapter

    def adapter=(new_adapter)
      @mutex.synchronize do
        return if @adapter.equal?(new_adapter)
        if @adapter && !async_adapter?
          @upstream_callbacks.each do |stream, cb|
            @adapter.unsubscribe(stream, cb) rescue nil
          end
        end
        @upstream_callbacks.clear
        @adapter = new_adapter
        unless async_adapter?
          @stream_shard_counts.each_key do |stream|
            cb = ->(payload) {
              json = payload.is_a?(String) ? payload : JSON.generate(payload)
              @engine.broadcast_raw(stream, json)
            }
            begin
              @adapter.subscribe(stream, cb)
              @upstream_callbacks[stream] = cb
            rescue StandardError
              nil
            end
          end
        end
      end
    end

    def async_adapter?
      return true if @adapter.nil?
      klass = @adapter.class.name.to_s
      klass.include?("SubscriptionAdapter::Async") ||
        klass.include?("SubscriptionAdapter::Inline") ||
        klass.include?("SubscriptionAdapter::Test")
    end

    def test_adapter?
      return false if @adapter.nil?
      @adapter.class.name.to_s.include?("SubscriptionAdapter::Test")
    end

    # Called by ActionCable.server.broadcast / adapter.broadcast
    def broadcast(stream, payload)
      json = payload.is_a?(String) ? payload : JSON.generate(payload)
      if test_adapter?
        @adapter.broadcast(stream.to_s, json)
        @engine.broadcast_raw(stream.to_s, json)
      elsif async_adapter?
        @engine.broadcast_raw(stream.to_s, json)
      else
        @adapter.broadcast(stream.to_s, json)
      end
    end

    # Invoked when a C reactor shard or listener map transitions a stream 0 -> 1 local subscribers
    def on_stream_activated(stream)
      @mutex.synchronize do
        prev = @stream_shard_counts.fetch(stream, 0)
        @stream_shard_counts[stream] = prev + 1
        return if async_adapter? || @upstream_callbacks.key?(stream)
        cb = ->(payload) {
          json = payload.is_a?(String) ? payload : JSON.generate(payload)
          @engine.broadcast_raw(stream, json)
        }
        begin
          @adapter.subscribe(stream, cb)
          @upstream_callbacks[stream] = cb
        rescue StandardError
          if prev == 0
            @stream_shard_counts.delete(stream)
          else
            @stream_shard_counts[stream] = prev
          end
          raise
        end
      end
    end

    # Invoked when a C reactor shard or listener map transitions a stream 1 -> 0 local subscribers
    def on_stream_deactivated(stream)
      @mutex.synchronize do
        return unless @stream_shard_counts.key?(stream)
        cnt = @stream_shard_counts[stream] - 1
        if cnt > 0
          @stream_shard_counts[stream] = cnt
          return
        end
        @stream_shard_counts.delete(stream)
        cb = @upstream_callbacks.delete(stream)
        @adapter.unsubscribe(stream, cb) if cb && !async_adapter?
      end
    end

    def shutdown
      @mutex.synchronize do
        unless async_adapter?
          @upstream_callbacks.each do |stream, cb|
            @adapter.unsubscribe(stream, cb) rescue nil
          end
        end
        @upstream_callbacks.clear
        @stream_shard_counts.clear
      end
    end
  end
end
