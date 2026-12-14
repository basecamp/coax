# frozen_string_literal: true

require "rake/testtask"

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

desc "Clean compiled extension artifacts"
task :clean do
  Dir.chdir("ext/coax") do
    sh "make clean" if File.exist?("Makefile")
    rm_f %w[Makefile mkmf.log coax_ext.so coax_ext.bundle coax_ext.dll]
  end
  rm_f Dir.glob("lib/coax/coax_ext.{so,bundle,dll}")
  rm_f "test/c/test_coax"
end

desc "Run standalone C tests with ASan and UBSan"
task :test_c do
  cc = ENV["CC"] || "cc"
  c_files = %w[
    ext/coax/platform.c
    ext/coax/buf.c
    ext/coax/ws.c
    ext/coax/conn.c
    ext/coax/pubsub.c
    ext/coax/stampede.c
    ext/coax/reactor.c
    test/c/test_coax.c
  ].select { |f| File.exist?(f) }

  backend =
    if RUBY_PLATFORM.include?("linux")
      "ext/coax/reactor_epoll.c"
    elsif RUBY_PLATFORM =~ /darwin|freebsd|openbsd|netbsd|dragonfly/
      "ext/coax/reactor_kqueue.c"
    else
      "ext/coax/reactor_poll.c"
    end
  c_files << backend if File.exist?(backend)

  flags = "-std=c11 -O1 -g -Wall -Wextra -Werror -fsanitize=address,undefined -Iext/coax -pthread"
  sh "#{cc} #{flags} #{c_files.join(' ')} -o test/c/test_coax"
  sh "./test/c/test_coax"
end

Rake::TestTask.new(:test_ruby) do |t|
  t.libs << "lib" << "test"
  t.test_files = FileList["test/unit/test_*.rb", "test/integration/test_*.rb"]
end

task test: [:compile, :test_c, :test_ruby]
task default: :test
