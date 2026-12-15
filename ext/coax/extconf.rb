# frozen_string_literal: true

require "mkmf"

# Enforce strict C11 with clean warnings
if RbConfig::CONFIG["CC"] =~ /gcc|clang|cc/
  $CFLAGS << " -std=c11 -O2 -Wall -Wextra -Wno-unused-parameter"
  $LDFLAGS << " -pthread" unless RbConfig::CONFIG["host_os"] =~ /mswin|mingw|cygwin/
end

have_func("rb_ext_ractor_safe", "ruby.h")

# Select platform reactor backend
host_os = RbConfig::CONFIG["host_os"]
case host_os
when /linux/
  $defs << "-DCOAX_BACKEND_EPOLL=1"
  backend_src = "reactor_epoll.c"
when /darwin|freebsd|openbsd|netbsd|dragonfly/
  $defs << "-DCOAX_BACKEND_KQUEUE=1"
  backend_src = "reactor_kqueue.c"
when /mswin|mingw|cygwin/
  $defs << "-DCOAX_BACKEND_POLL=1"
  # Link ws2_32 before LIBRUBYARG so Winsock symbols (send/recv/socket/setsockopt)
  # resolve to ws2_32.dll instead of libruby's CRT-fd socket wrappers.
  $LOCAL_LIBS << " -lws2_32"
  have_library("ws2_32")
  have_library("bcrypt")
  backend_src = "reactor_poll.c"
else
  $defs << "-DCOAX_BACKEND_POLL=1"
  backend_src = "reactor_poll.c"
end

$srcs = %w[
  coax_ext.c
  platform.c
  buf.c
  ws.c
  conn.c
  pubsub.c
  stampede.c
  reactor.c
] + [backend_src]

$srcs.select! { |f| File.exist?(File.join(__dir__, f)) }

create_makefile("coax/coax_ext")
