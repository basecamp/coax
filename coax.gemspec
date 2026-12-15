# frozen_string_literal: true

require_relative "lib/coax/version"

Gem::Specification.new do |spec|
  spec.name = "coax"
  spec.version = Coax::VERSION
  spec.authors = ["Stanko K.R."]
  spec.email = "stanko@37signals.com"
  spec.summary = "ActionCable, but faster and more efficient"
  spec.description = <<~DESC
    Coax is a drop-in native accelerator for ActionCable.
    Same Channels, same Connections, just faster, or more efficient, or both.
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
