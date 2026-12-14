# frozen_string_literal: true

$LOAD_PATH.unshift File.expand_path("../../lib", __dir__)

require "rails"
require "action_controller/railtie"
require "action_cable/engine"
require "active_record/railtie" if ENV["ADAPTER"] == "solid_cable"
require "digest"
require "json"

USE_COAX     = ENV.fetch("COAX", "1") == "1"
ADAPTER      = ENV.fetch("ADAPTER", "async")
CHECK_ORIGIN = ENV.fetch("CHECK_ORIGIN", "0") == "1"

require "solid_cable" if ADAPTER == "solid_cable"
require "coax" if USE_COAX

module DummyEvents
  @mutex = Mutex.new
  @list = []

  class << self
    def record(kind, payload = {})
      @mutex.synchronize { @list << { kind: kind.to_s }.merge(payload) }
    end

    def all
      @mutex.synchronize { @list.dup }
    end

    def clear!
      @mutex.synchronize { @list.clear }
    end
  end
end

# Minimal ActiveModel-like object for testing `stream_for` / `broadcast_to`
DummyRoom = Struct.new(:id) do
  def to_gid_param
    "dummy_room_#{id}"
  end
end

module Dummy
  class Application < Rails::Application
    config.root = File.expand_path(__dir__)
    config.load_defaults 8.1
    config.eager_load = false
    config.secret_key_base = "coax_dummy_secret_key_base_0123456789abcdef0123456789abcdef"
    config.hosts.clear
    config.action_controller.allow_forgery_protection = false
    config.logger = Logger.new(IO::NULL)
    config.log_level = :fatal
    config.action_cable.logger = Logger.new(IO::NULL)

    if CHECK_ORIGIN
      config.action_cable.disable_request_forgery_protection = false
      config.action_cable.allowed_request_origins = ["http://allowed.test", %r{\Ahttp://127\.0\.0\.1:\d+\z}]
    else
      config.action_cable.disable_request_forgery_protection = true
    end

    cable_cfg =
      case ADAPTER
      when "redis"
        { "adapter" => "redis", "url" => ENV.fetch("REDIS_URL", "redis://127.0.0.1:6379/0"), "channel_prefix" => "coax_test" }
      when "solid_cable"
        { "adapter" => "solid_cable", "polling_interval" => "0.01.seconds", "message_retention" => "1.hour" }
      else
        { "adapter" => "async" }
      end
    config.action_cable.cable = cable_cfg

    if USE_COAX
      config.coax.worker_threads = 4
      config.coax.ractor_workers = ENV.fetch("RACTOR_WORKERS", "2").to_i
      config.coax.heartbeat_interval_ms = ENV.fetch("HEARTBEAT_MS", "60000").to_i
      config.coax.max_pending_handshakes = 20_000
    end

    routes.append do
      mount ActionCable.server => "/cable"
      get  "/health"       => "bench#health"
      post "/login"        => "bench#login"
      get  "/stats"        => "bench#stats"
      get  "/events"       => "bench#events"
      post "/events/clear" => "bench#clear_events"
      post "/broadcast"    => "bench#broadcast"
    end
  end
end

if ADAPTER == "solid_cable"
  db_path = ENV.fetch("SOLID_CABLE_DB", "/tmp/coax_solid_cable_#{Process.pid}.sqlite3")
  ENV["DATABASE_URL"] = "sqlite3:#{db_path}"
end

module ApplicationCable
  class Connection < ActionCable::Connection::Base
    identified_by :current_user_id

    def connect
      uid = cookies.signed[:session_user] || env["HTTP_X_USER_ID"] || request.params[:user_id] || "anon"
      reject_unauthorized_connection if uid == "banned"
      self.current_user_id = uid
    end

    def disconnect
      DummyEvents.record(:disconnect, user: current_user_id)
    end
  end

  class Channel < ActionCable::Channel::Base
  end
end

# 1. Stateless channel (uses symbol params[:room], speak, 0-arity ping_zero, default receive)
class ChatChannel < ApplicationCable::Channel
  def subscribed
    if params[:room] == "forbidden"
      reject
      return
    end
    stream_from "chat_#{params[:room]}"
  end

  def speak(data)
    ActionCable.server.broadcast("chat_#{params[:room]}", {
      text: data["text"],
      from: current_user_id
    })
  end

  def ping_zero
    transmit(pong: true, user: current_user_id)
  end

  def receive(data)
    transmit(received_raw: data["payload"], user: current_user_id)
  end
end

# 2. Stateful channel -> auto-pins in Ruby to preserve @count across messages
class CounterChannel < ApplicationCable::Channel
  def subscribed
    @count = 0
  end

  def inc(_data = nil)
    @count += 1
    transmit(count: @count, user: current_user_id)
  end
end

# 3. Starts hibernated, promotes to pinned mid-session when an RPC sets an ivar
class PromotableChannel < ApplicationCable::Channel
  def subscribed
    stream_from "promotable_#{params[:id]}"
  end

  def set_memo(data)
    @memo = data["value"]
    transmit(memo: @memo)
  end

  def get_memo
    transmit(memo: @memo)
  end
end

# 4. Custom stream_from Ruby callback -> auto-pins in Ruby
class TransformChannel < ApplicationCable::Channel
  def subscribed
    stream_from("transform_#{params[:id]}") do |payload|
      data = payload.is_a?(String) ? JSON.parse(payload) : payload
      transmit(doubled: data["v"].to_i * 2)
    end
  end
end

# 5. Stateless channel with ActiveSupport on_subscribe / on_unsubscribe callbacks (Campfire PresenceChannel pattern)
class PresenceCallbackChannel < ApplicationCable::Channel
  on_subscribe   :mark_online,  unless: :subscription_rejected?
  on_unsubscribe :mark_offline, unless: :subscription_rejected?

  def subscribed
    if params[:room_id].to_s == "0"
      reject
      return
    end
    stream_from "presence_#{params[:room_id]}"
  end

  private

  def mark_online
    DummyEvents.record(:on_subscribe, user: current_user_id, room_id: params[:room_id])
  end

  def mark_offline
    DummyEvents.record(:on_unsubscribe, user: current_user_id, room_id: params[:room_id])
  end
end

# 6. Multi-stream channel testing stop_stream_from & stop_all_streams
class MultiStreamChannel < ApplicationCable::Channel
  def subscribed
    stream_from "multi_a_#{params[:id]}"
    stream_from "multi_b_#{params[:id]}"
  end

  def drop_a
    stop_stream_from "multi_a_#{params[:id]}"
    transmit(dropped: "a")
  end

  def drop_all
    stop_all_streams
    transmit(dropped: "all")
  end
end

# 7. Model-based stream_for / broadcast_to
class ModelStreamChannel < ApplicationCable::Channel
  def subscribed
    stream_for DummyRoom.new(params[:id])
  end
end

# 8. Opt-in parallel Ractor channel -> runs off main Ractor when Coax Ractors enabled
class ComputeChannel < ApplicationCable::Channel
  ractor_safe! if respond_to?(:ractor_safe!)

  def subscribed
    stream_from "compute"
  end

  def sign(data)
    digest = Digest::SHA256.hexdigest(data["text"].to_s)
    transmit(
      digest: digest,
      user: connection.current_user_id,
      ractor: Ractor.current.name,
      is_main_ractor: Ractor.current == Ractor.main
    )
  end
end

class BenchController < ActionController::Base
  skip_forgery_protection

  def health
    render json: { ok: true, coax: USE_COAX, adapter: ADAPTER }
  end

  def login
    body = JSON.parse(request.raw_post)
    cookies.signed[:session_user] = body["user_id"]
    render json: { ok: true, user_id: body["user_id"] }
  end

  def stats
    GC.start(full_mark: true, immediate_sweep: true)
    rss_kb = File.readable?("/proc/self/status") ? File.read("/proc/self/status")[/VmRSS:\s+(\d+)\s+kB/, 1].to_i : 0
    render json: {
      rss_kb: rss_kb,
      heap_live_slots: GC.stat(:heap_live_slots),
      coax: USE_COAX ? Coax.stats : nil
    }
  end

  def events
    render json: { events: DummyEvents.all }
  end

  def clear_events
    DummyEvents.clear!
    render json: { ok: true }
  end

  def broadcast
    body = JSON.parse(request.raw_post)
    if body["model_id"]
      ModelStreamChannel.broadcast_to(DummyRoom.new(body["model_id"]), body["payload"])
    elsif body["raw"]
      ActionCable.server.broadcast(body["stream"], body["raw"], coder: nil)
    else
      ActionCable.server.broadcast(body["stream"], body["payload"])
    end
    render json: { ok: true }
  end
end

Dummy::Application.initialize!

if ADAPTER == "solid_cable"
  ActiveRecord::Schema.verbose = false
  ActiveRecord::Schema.define do
    create_table "solid_cable_messages", force: :cascade do |t|
      t.binary "channel", limit: 1024, null: false
      t.binary "payload", limit: 536_870_912, null: false
      t.datetime "created_at", null: false
      t.integer "channel_hash", limit: 8, null: false
      t.index ["channel_hash"], name: "index_solid_cable_messages_on_channel_hash"
      t.index ["created_at"], name: "index_solid_cable_messages_on_created_at"
    end
  end
end
