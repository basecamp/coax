# frozen_string_literal: true

require_relative "../test_helper"
require "net/http"
require "open3"

class TestActionCableJsClient < Minitest::Test
  def test_rails_shipped_actioncable_esm_js_works_end_to_end_with_coax
    ac_spec = Gem::Specification.find_by_name("actioncable")
    esm_path = File.join(ac_spec.full_gem_path, "app/assets/javascripts/actioncable.esm.js")
    skip "actioncable.esm.js not found" unless File.exist?(esm_path)

    node_ok = system("node", "-v", out: IO::NULL, err: IO::NULL)
    skip "node not available" unless node_ok

    port = TCPServer.open("127.0.0.1", 0) { |s| s.addr[1] }
    app_path = File.expand_path("../dummy/app.rb", __dir__)
    js_test = File.expand_path("../js/actioncable_client_e2e.mjs", __dir__)

    pid = spawn(
      { "COAX" => "1", "ADAPTER" => "async", "RACTOR_WORKERS" => "2", "HEARTBEAT_MS" => "200" },
      RbConfig.ruby, "-e",
      "require #{app_path.inspect}; require 'puma'; require 'puma/launcher'; " \
      "conf = Puma::Configuration.new { |c| c.app(Dummy::Application); c.bind('tcp://127.0.0.1:#{port}'); c.threads(2, 4); c.quiet }; " \
      "Puma::Launcher.new(conf).run",
      out: IO::NULL, err: IO::NULL
    )

    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 10.0
    loop do
      begin
        res = Net::HTTP.get_response(URI("http://127.0.0.1:#{port}/health"))
        break if res.code == "200"
      rescue StandardError
        raise "Puma failed to boot" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
        sleep 0.05
      end
    end

    out, err, status = Open3.capture3(
      { "ACTIONCABLE_ESM_PATH" => esm_path, "PORT" => port.to_s },
      "node", js_test
    )
    assert status.success?, "actioncable.esm.js E2E failed:\nSTDOUT:\n#{out}\nSTDERR:\n#{err}"
    assert_includes out, "PASS: Real Rails actioncable.esm.js E2E suite succeeded!"
  ensure
    if pid
      Process.kill("KILL", pid) rescue nil
      Process.waitpid(pid) rescue nil
    end
  end
end
