# frozen_string_literal: true

require "rake/testtask"
require "rubygems/package_task"
require "rbconfig"

COAX_GEMSPEC = Gem::Specification.load(File.expand_path("coax.gemspec", __dir__))

COAX_NATIVE_PLATFORMS = %w[
  x86_64-linux-gnu
  aarch64-linux-gnu
  x86_64-linux-musl
  aarch64-linux-musl
  arm64-darwin
  x86_64-darwin
  x64-mingw-ucrt
].freeze

def coax_host_os
  RbConfig::CONFIG["host_os"]
end

def coax_windows?
  coax_host_os =~ /mswin|mingw|cygwin/
end

def coax_c_sources(backend_file)
  %w[
    ext/coax/platform.c
    ext/coax/buf.c
    ext/coax/ws.c
    ext/coax/conn.c
    ext/coax/pubsub.c
    ext/coax/stampede.c
    ext/coax/reactor.c
  ] + [backend_file]
end

def coax_c_flags
  base = "-std=c11 -O1 -g -Wall -Wextra -Werror -Iext/coax"
  if coax_windows?
    base
  else
    "#{base} -fsanitize=address,undefined -pthread"
  end
end

def coax_c_libs
  coax_windows? ? "-lws2_32 -lbcrypt" : ""
end

Gem::PackageTask.new(COAX_GEMSPEC) do |pkg|
  pkg.need_tar = false
  pkg.need_zip = false
end

begin
  require "rake/extensiontask"

  Rake::ExtensionTask.new("coax_ext", COAX_GEMSPEC) do |ext|
    ext.ext_dir = "ext/coax"
    ext.lib_dir = "lib/coax"
    ext.cross_compile = true
    ext.cross_platform = COAX_NATIVE_PLATFORMS
    ext.cross_compiling do |spec|
      spec.extensions = []
      spec.files.reject! { |f| f.start_with?("ext/") }
      spec.required_ruby_version = [">= 4.0.0", "< 4.1.dev"]
    end
  end
rescue LoadError
  desc "Compile the C11 native extension"
  task :compile do
    Dir.chdir("ext/coax") do
      sh RbConfig.ruby, "extconf.rb" unless File.exist?("Makefile")
      sh "make"
    end
    ext_so = Dir.glob("ext/coax/coax_ext.{so,bundle,dll}").first
    if ext_so
      mkdir_p "lib/coax"
      cp ext_so, "lib/coax/"
    end
  end
end

desc "Clean compiled extension and test artifacts"
task :clean do
  Dir.chdir("ext/coax") do
    sh "make clean" if File.exist?("Makefile")
    rm_f %w[Makefile mkmf.log coax_ext.so coax_ext.bundle coax_ext.dll]
  end
  rm_rf %w[tmp pkg]
  rm_f Dir.glob("lib/coax/coax_ext.{so,bundle,dll}")
  rm_rf Dir.glob("lib/coax/[0-9].*")
  rm_f %w[test/c/test_coax test/c/test_coax.exe test/c/test_coax_poll test/c/test_coax_tsan test/c/fuzz_ws test/c/fuzz_ws.exe]
end

desc "Run C11 extension unit tests (native backend, ASan + UBSan)"
task :test_c do
  cc = ENV["CC"] || "cc"
  backend =
    if coax_host_os =~ /linux/
      "ext/coax/reactor_epoll.c"
    elsif coax_host_os =~ /darwin|freebsd|openbsd|netbsd|dragonfly/
      "ext/coax/reactor_kqueue.c"
    else
      "ext/coax/reactor_poll.c"
    end

  bin = coax_windows? ? "test/c/test_coax.exe" : "test/c/test_coax"
  srcs = (coax_c_sources(backend) + ["test/c/test_coax.c"]).join(" ")
  sh "#{cc} #{coax_c_flags} #{srcs} -o #{bin} #{coax_c_libs}".strip
  sh(coax_windows? ? bin : "./#{bin}")
end

desc "Run C11 extension unit tests against portable poll backend (ASan + UBSan)"
task :test_c_poll do
  next if coax_windows? # Windows already tests reactor_poll.c in :test_c
  cc = ENV["CC"] || "cc"
  srcs = (coax_c_sources("ext/coax/reactor_poll.c") + ["test/c/test_coax.c"]).join(" ")
  sh "#{cc} -DCOAX_BACKEND_POLL=1 #{coax_c_flags} #{srcs} -o test/c/test_coax_poll"
  sh "./test/c/test_coax_poll"
end

desc "Run C11 extension unit tests under ThreadSanitizer (data race detection)"
task :test_c_tsan do
  next if coax_windows?
  cc = ENV["CC"] || "cc"
  backend =
    if coax_host_os =~ /linux/
      "ext/coax/reactor_epoll.c"
    elsif coax_host_os =~ /darwin|freebsd|openbsd|netbsd|dragonfly/
      "ext/coax/reactor_kqueue.c"
    else
      "ext/coax/reactor_poll.c"
    end
  srcs = (coax_c_sources(backend) + ["test/c/test_coax.c"]).join(" ")
  sh "#{cc} -std=c11 -O1 -g -Wall -Wextra -Werror -Iext/coax -fsanitize=thread -pthread #{srcs} -o test/c/test_coax_tsan"
  sh "./test/c/test_coax_tsan"
end

desc "Run WebSocket parser fuzzer (200,000 mutated inputs under ASan + UBSan)"
task :test_fuzz do
  cc = ENV["CC"] || "cc"
  bin = coax_windows? ? "test/c/fuzz_ws.exe" : "test/c/fuzz_ws"
  srcs = %w[ext/coax/platform.c ext/coax/buf.c ext/coax/ws.c test/c/fuzz_ws.c].join(" ")
  sh "#{cc} #{coax_c_flags} #{srcs} -o #{bin} #{coax_c_libs}".strip
  sh(coax_windows? ? bin : "./#{bin}")
end

Rake::TestTask.new(:test_unit) do |t|
  t.libs << "lib" << "test"
  t.test_files = FileList["test/unit/test_*.rb"]
end

Rake::TestTask.new(:test_ruby) do |t|
  t.libs << "lib" << "test"
  t.test_files = FileList["test/unit/test_*.rb", "test/integration/test_*.rb"]
end

desc "Run all C11 extension, portable poll, TSan, fuzzer, Ruby unit, Rails integration, and JS E2E tests"
task test: [:compile, :test_c, :test_c_poll, :test_c_tsan, :test_fuzz, :test_ruby]

namespace :package do
  desc "Build the source (ruby) fallback gem into pkg/"
  task :source do
    mkdir_p "pkg"
    gem_file = "pkg/coax-#{COAX_GEMSPEC.version}.gem"
    sh "gem", "build", "coax.gemspec", "--output", gem_file
  end

  desc "Cross-compile precompiled native gems for all major platforms via rake-compiler-dock"
  task :native do
    require "rake_compiler_dock"

    platforms =
      if ENV["PLATFORMS"] && !ENV["PLATFORMS"].empty?
        ENV["PLATFORMS"].split(",").map(&:strip)
      else
        COAX_NATIVE_PLATFORMS
      end

    mkdir_p "pkg"
    platforms.each do |platform|
      puts "\n==> Building precompiled gem for #{platform}..."
      ruby_cc_filter = 'puts ENV.fetch("RUBY_CC_VERSION").split(":").select { |v| Gem::Version.new(v) >= Gem::Version.new("4.0.0") }.join(":")'
      cmd = <<~SH.tr("\n", " ").strip
        RUBY_CC_VERSION=$(ruby -e '#{ruby_cc_filter}')
        rake native:#{platform} pkg/coax-#{COAX_GEMSPEC.version}-#{platform}.gem
      SH
      RakeCompilerDock.sh(cmd, platform: platform)
    end
  end

  desc "Build source gem + all precompiled platform gems into pkg/"
  task all: [:source, :native]
end

desc "Build and publish source + precompiled platform gems to RubyGems (supports -- --1p-item ITEM or ONEPASSWORD_ITEM, DRY_RUN=1)"
task :publish do
  require "open3"
  require "optparse"

  onepassword_item = ENV["ONEPASSWORD_ITEM"]
  dry_run = ENV["DRY_RUN"] == "1"
  skip_tag = ENV["SKIP_TAG"] == "1"
  allow_dirty = ENV["ALLOW_DIRTY"] == "1"

  if (sep = ARGV.index("--"))
    extra = ARGV[(sep + 1)..]
    OptionParser.new do |o|
      o.on("--1p-item ITEM", "1Password item name/ID to fetch RubyGems OTP from via `op`") { |v| onepassword_item = v }
      o.on("--dry-run", "Build gems without pushing or tagging") { dry_run = true }
      o.on("--skip-tag", "Skip creating and pushing git tag") { skip_tag = true }
      o.on("--allow-dirty", "Allow publishing with a dirty git working tree") { allow_dirty = true }
    end.parse!(extra.dup)
    # Prevent Rake from treating extra args after `--` as task names
    extra.each { |arg| task(arg.to_sym) {} }
  end

  unless allow_dirty
    status = `git status --porcelain`.strip
    abort "Working tree is dirty. Commit or stash changes first (or set ALLOW_DIRTY=1)." unless status.empty?
  end

  version = COAX_GEMSPEC.version.to_s
  tag = "v#{version}"

  platforms =
    if ENV["PLATFORMS"] && !ENV["PLATFORMS"].empty?
      ENV["PLATFORMS"].split(",").map(&:strip)
    else
      COAX_NATIVE_PLATFORMS
    end

  rm_rf "pkg"
  Rake::Task["package:all"].invoke

  expected_gems = ["pkg/coax-#{version}.gem"] + platforms.map { |p| "pkg/coax-#{version}-#{p}.gem" }
  missing = expected_gems.reject { |path| File.exist?(path) }
  abort "Missing expected gem artifacts:\n  #{missing.join("\n  ")}" unless missing.empty?

  puts "\n==> Built #{expected_gems.size} gems for coax #{version}:"
  expected_gems.each do |path|
    size_kb = (File.size(path) / 1024.0).round(1)
    puts "  #{path} (#{size_kb} KB)"
  end

  if dry_run
    puts "\nDRY_RUN=1 set — skipping `gem push` and git tag `#{tag}`."
    next
  end

  expected_gems.each do |path|
    if onepassword_item && !onepassword_item.empty?
      otp, err, st = Open3.capture3("op", "item", "get", onepassword_item, "--otp")
      otp = otp.strip
      abort "Failed to fetch OTP from 1Password item #{onepassword_item.inspect}: #{err.strip}" unless st.success? && !otp.empty?

      puts "gem push #{path} (using OTP from 1Password item #{onepassword_item.inspect})"
      ok = system({ "GEM_HOST_OTP_CODE" => otp }, "gem", "push", path)
      abort "gem push failed for #{path}" unless ok
    else
      sh "gem", "push", path
    end
  end

  unless skip_tag
    unless system("git", "rev-parse", "-q", "--verify", "refs/tags/#{tag}", out: File::NULL, err: File::NULL)
      sh "git", "tag", "-a", tag, "-m", "Release #{version}"
      sh "git", "push", "origin", tag
    end
  end
end

task default: :test
