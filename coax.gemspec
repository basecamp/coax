# frozen_string_literal: true

require_relative "lib/coax/version"

Gem::Specification.new do |spec|
  spec.name = "coax"
  spec.version = Coax::VERSION
  spec.authors = ["Coax Contributors"]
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
    "bug_tracker_uri" => "#{spec.homepage}/issues"
  }

  spec.files = Dir.glob("lib/**/*.rb") +
               Dir.glob("ext/coax/**/*.{c,h,rb}") +
               Dir.glob("docs/**/*").select { |f| File.file?(f) } +
               %w[README.md LICENSE coax.gemspec]
  spec.require_paths = ["lib"]
  spec.extensions = ["ext/coax/extconf.rb"]

  spec.add_dependency "actioncable", ">= 7.0"
end
