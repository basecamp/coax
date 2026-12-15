# frozen_string_literal: true

require_relative "lib/coax/version"

Gem::Specification.new do |spec|
  spec.name = "coax"
  spec.version = Coax::VERSION
  spec.authors = ["Stanko K.R."]
  spec.email = "stanko@37signals.com"
  spec.summary = "Native C11 accelerator for Rails ActionCable"
  spec.description = <<~DESC
    Coax is a drop-in native C11 accelerator for Rails ActionCable that slashes
    per-connection memory, moves WebSocket I/O, heartbeats, and pub/sub fan-out
    off the Ruby GVL, hibernates idle channels, and absorbs connection stampedes.
  DESC
  spec.homepage = "https://github.com/basecamp/coax"
  spec.license = "MIT"
  spec.required_ruby_version = ">= 4.0.0"

  spec.metadata = {
    "source_code_uri" => spec.homepage,
    "bug_tracker_uri" => "#{spec.homepage}/issues",
    "rubygems_mfa_required" => "true"
  }

  spec.files = Dir.glob("lib/**/*.rb") +
               Dir.glob("ext/coax/**/*.{c,h,rb}") +
               %w[LICENSE]
  spec.require_paths = ["lib"]
  spec.extensions = ["ext/coax/extconf.rb"]

  spec.add_dependency "actioncable", ">= 7.0"
end
