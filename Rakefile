# frozen_string_literal: true

require "rake/testtask"
require "rbconfig"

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

desc "Clean compiled extension and test artifacts"
task :clean do
  Dir.chdir("ext/coax") do
    sh "make clean" if File.exist?("Makefile")
    rm_f %w[Makefile mkmf.log coax_ext.so coax_ext.bundle coax_ext.dll]
  end
  rm_f Dir.glob("lib/coax/coax_ext.{so,bundle,dll}")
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

desc "Run Ruby unit tests"
task :test_unit do
  if coax_windows?
    sh RbConfig.ruby, "-Ilib:test", "test/unit/test_protocol_and_pubsub.rb", "-v"
  end
  files = FileList["test/unit/test_*.rb"]
  sh RbConfig.ruby, "-Ilib:test", "-e", "ARGV.each { |f| require File.expand_path(f) }", *files
end

Rake::TestTask.new(:test_ruby) do |t|
  t.libs << "lib" << "test"
  t.test_files = FileList["test/unit/test_*.rb", "test/integration/test_*.rb"]
end

desc "Run all C11 extension, portable poll, TSan, fuzzer, Ruby unit, Rails integration, and JS E2E tests"
task test: [:compile, :test_c, :test_c_poll, :test_c_tsan, :test_fuzz, :test_ruby]

task default: :test
