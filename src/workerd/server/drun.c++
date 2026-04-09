// Copyright (c) 2017-2022 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

// drun: A simple command-line tool to run a JavaScript file as a Workers handler.
//
// Usage:
//   drun [options] <script.js>
//
// The script should export a default fetch handler (ES modules syntax):
//
//   export default {
//     async fetch(request, env) {
//       return new Response("Hello, world!");
//     }
//   };
//
// Permission flags:
//   -A, --allow-all                     Allow all permissions
//   -N, --allow-net                     Allow outbound network access (fetch)
//   -R                                  Allow file system read (cwd)
//       --allow-read=<path>,<path>,...  Allow reads from specific paths
//   -W                                  Allow file system write (cwd)
//       --allow-write=<path>,<path>,... Allow writes to specific paths
//   -E, --allow-env                     Allow environment variable access
//
// File system access is exposed as a single env.FS service binding backed by the
// narrowest directory that contains all allowed paths.

#include "server.h"

#include <workerd/io/worker-fs.h>
#include <workerd/jsg/setup.h>
#include <workerd/rust/cxx-integration/lib.rs.h>
#include <workerd/server/v8-platform-impl.h>
#include <workerd/server/workerd.capnp.h>
#include <workerd/util/autogate.h>
#include <workerd/util/entropy.h>

#include <capnp/message.h>
#include <kj/filesystem.h>
#include <kj/io.h>
#include <kj/main.h>

#ifndef _WIN32
#include <kj/async-unix.h>
#include <arpa/inet.h>
#include <netdb.h>
#else
#include <kj/async-win32.h>
#include <ws2tcpip.h>
#endif

#ifdef __APPLE__
#include <crt_externs.h>
#define environ (*_NSGetEnviron())
#else
extern char** environ;
#endif

#include <workerd/util/use-perfetto-categories.h>

namespace workerd::server {
namespace {

class EntropySourceImpl: public kj::EntropySource {
 public:
  void generate(kj::ArrayPtr<kj::byte> buffer) override {
    getEntropy(buffer);
  }
};

// Parse a comma-separated list of values into a vector.
void parseCommaSeparated(kj::StringPtr value, kj::Vector<kj::String>& out) {
  size_t start = 0;
  for (size_t i = 0; i <= value.size(); i++) {
    if (i == value.size() || value[i] == ',') {
      if (i > start) {
        out.add(kj::str(value.slice(start, i)));
      }
      start = i + 1;
    }
  }
}

// A parsed --allow-net rule.
struct NetRule {
  kj::String host;                    // hostname, CIDR, or keyword
  bool readonly = false;              // only GET/HEAD/OPTIONS
  kj::Vector<kj::String> paths;      // allowed path prefixes (empty = all)

  bool hasRestrictions() const { return readonly || !paths.empty(); }
};

// Split a --allow-net value into entries, respecting brackets.
// e.g. "example.com[readonly],api.io[path=/v1,readonly]" → two entries.
kj::Vector<kj::String> splitNetEntries(kj::StringPtr value) {
  kj::Vector<kj::String> entries;
  size_t start = 0;
  int depth = 0;
  for (size_t i = 0; i <= value.size(); i++) {
    if (i < value.size()) {
      if (value[i] == '[') depth++;
      else if (value[i] == ']') depth--;
      else if (value[i] == ',' && depth == 0) {
        if (i > start) entries.add(kj::str(value.slice(start, i)));
        start = i + 1;
        continue;
      }
    } else {
      if (i > start) entries.add(kj::str(value.slice(start, i)));
    }
  }
  return entries;
}

// Parse "host[opt1,opt2,...]" into a NetRule.
NetRule parseNetRule(kj::StringPtr entry) {
  NetRule rule;
  KJ_IF_SOME(bracketPos, entry.findFirst('[')) {
    rule.host = kj::str(entry.first(bracketPos));
    // Find closing bracket.
    auto afterBracket = entry.slice(bracketPos + 1);
    // Find closing bracket and extract the options substring.
    size_t optsLen = afterBracket.size();
    KJ_IF_SOME(closePos, afterBracket.findFirst(']')) {
      optsLen = closePos;
    }
    auto opts = kj::str(afterBracket.first(optsLen));
    // Parse comma-separated options within brackets.
    kj::Vector<kj::String> optList;
    parseCommaSeparated(opts, optList);
    for (auto& opt : optList) {
      kj::StringPtr o = opt;
      if (o == "readonly") {
        rule.readonly = true;
      } else if (o.startsWith("path=")) {
        rule.paths.add(kj::str(o.slice(5)));
      }
    }
  } else {
    rule.host = kj::str(entry);
  }
  return rule;
}

class DrunMain {
 public:
  DrunMain(kj::ProcessContext& context): context(context) {}

  kj::MainFunc getMain() {
    return kj::MainBuilder(context, "drun 0.1",
            "Runs a JavaScript file as a Cloudflare Worker.\n"
            "The script should export a default fetch handler (ES modules syntax).\n\n"
            "Permissions are denied by default. Use --allow-* flags to grant access.\n\n"
            "File system access is exposed as a single env.FS service binding.\n"
            "  -R grants read access to cwd; --allow-read=<paths> restricts to those paths.\n"
            "  -W grants write access to cwd; --allow-write=<paths> restricts to those paths.\n"
            "  Multiple paths are served from their deepest common ancestor directory.\n"
            "With --allow-env, all current environment variables are exposed on env.")
        .addOptionWithArg({"port"}, KJ_BIND_METHOD(*this, setPort), "<port>",
            "Port to listen on (default: 8080)")
        .addOptionWithArg({"inspector"}, KJ_BIND_METHOD(*this, setInspector), "<addr>",
            "Enable the DevTools inspector on the given address (e.g. localhost:9229)")
        // Permission flags
        .addOption({'A', "allow-all"}, KJ_BIND_METHOD(*this, setAllowAll),
            "Allow all permissions.")
        .addOption({'R'}, KJ_BIND_METHOD(*this, setAllowReadCwd),
            "Allow file system read access from the current directory.")
        .addOptionWithArg({"allow-read"}, KJ_BIND_METHOD(*this, setAllowReadPaths),
            "<path>[,<path>...]",
            "Allow file system read access from the given paths.\n"
            "  --allow-read=/etc  |  --allow-read=/etc,/var/log")
        .addOption({'W'}, KJ_BIND_METHOD(*this, setAllowWriteCwd),
            "Allow file system write access to the current directory.")
        .addOptionWithArg({"allow-write"}, KJ_BIND_METHOD(*this, setAllowWritePaths),
            "<path>[,<path>...]",
            "Allow file system write access to the given paths.\n"
            "  --allow-write=/tmp  |  --allow-write=/tmp,/var/data")
        .addOption({'N'}, KJ_BIND_METHOD(*this, setAllowNetAll),
            "Allow all outbound network access.")
        .addOptionWithArg({"allow-net"}, KJ_BIND_METHOD(*this, setAllowNetHosts),
            "<host>[,<host>...]",
            "Allow network access to specific hosts. Accepts CIDR notation (192.0.2.0/24),\n"
            "special keywords (public, private, local), or hostnames (resolved at startup).\n"
            "  --allow-net=example.com  |  --allow-net=example.com,api.github.com")
        .addOption({'E'}, KJ_BIND_METHOD(*this, setAllowEnvAll),
            "Allow access to all environment variables.")
        .addOptionWithArg({"allow-env"}, KJ_BIND_METHOD(*this, setAllowEnvKeys),
            "<KEY>[,<KEY>...]",
            "Allow access to specific environment variables.\n"
            "  --allow-env=HOME  |  --allow-env=HOME,PATH,USER")
        .addOptionWithArg({"outbound-worker"}, KJ_BIND_METHOD(*this, setOutboundWorker), "<file>",
            "Use a custom outbound worker from a file. The worker intercepts all\n"
            "outbound fetch() calls. It receives the original request and env.BACKEND\n"
            "to forward to the real network.\n"
            "  drun --outbound-worker=proxy.js -N script.js")
        .addOptionWithArg({"outbound-worker-script"}, KJ_BIND_METHOD(*this, setOutboundWorkerScript), "<code>",
            "Use an inline outbound worker script. Same as --outbound-worker but\n"
            "the code is provided directly.\n"
            "  drun --outbound-worker-script='export default { async fetch(req, env) { ... } }' -N script.js")
        .addOptionWithArg({'e', "eval"}, KJ_BIND_METHOD(*this, setEval), "<code>",
            "Evaluate inline JavaScript instead of reading from a file.\n"
            "The code is wrapped in an ES module with a default fetch handler.\n"
            "  drun -e 'return new Response(\"hello\")'")
        .expectOptionalArg("<script>", KJ_BIND_METHOD(*this, setScript))
        .callAfterParsing(KJ_BIND_METHOD(*this, run))
        .build();
  }

 private:
  kj::ProcessContext& context;
  kj::Maybe<kj::StringPtr> scriptPath;
  kj::Maybe<kj::String> evalCode;
  uint port = 8080;
  kj::Maybe<kj::StringPtr> inspectorAddr;

  bool allowAll = false;
  bool envAllAll = false;  // -E: expose all env vars
  kj::Vector<kj::String> envKeys;  // --allow-env=KEY: specific keys
  kj::Vector<kj::String> readPaths;   // paths from --allow-read / -R
  kj::Vector<kj::String> writePaths;  // paths from --allow-write / -W
  bool fsEnabled = false;
  bool netEnabled = false;
  kj::Vector<NetRule> netRules;  // parsed --allow-net rules
  bool scriptMode = false;  // -e without export: run and exit
  kj::Maybe<kj::StringPtr> outboundWorkerFile;  // --outbound-worker=<file>
  kj::Maybe<kj::String> outboundWorkerScript;   // --outbound-worker-script=<code>

  kj::MainBuilder::Validity setPort(kj::StringPtr value) {
    KJ_IF_SOME(p, value.tryParseAs<uint>()) {
      port = p;
      return true;
    } else {
      return kj::str("invalid port: ", value);
    }
  }

  kj::MainBuilder::Validity setInspector(kj::StringPtr value) {
    inspectorAddr = value;
    return true;
  }

  kj::MainBuilder::Validity setAllowAll() {
    allowAll = true;
    return true;
  }

  kj::MainBuilder::Validity setAllowReadCwd() {
    fsEnabled = true;
    readPaths.add(kj::str("."));
    return true;
  }

  kj::MainBuilder::Validity setAllowReadPaths(kj::StringPtr value) {
    fsEnabled = true;
    parseCommaSeparated(value, readPaths);
    return true;
  }

  kj::MainBuilder::Validity setAllowWriteCwd() {
    fsEnabled = true;
    writePaths.add(kj::str("."));
    return true;
  }

  kj::MainBuilder::Validity setAllowWritePaths(kj::StringPtr value) {
    fsEnabled = true;
    parseCommaSeparated(value, writePaths);
    return true;
  }

  kj::MainBuilder::Validity setAllowNetAll() {
    netEnabled = true;
    return true;
  }

  kj::MainBuilder::Validity setAllowNetHosts(kj::StringPtr value) {
    netEnabled = true;
    auto entries = splitNetEntries(value);
    for (auto& entry : entries) {
      netRules.add(parseNetRule(entry));
    }
    return true;
  }

  kj::MainBuilder::Validity setAllowEnvAll() {
    envAllAll = true;
    return true;
  }

  kj::MainBuilder::Validity setAllowEnvKeys(kj::StringPtr value) {
    parseCommaSeparated(value, envKeys);
    return true;
  }

  kj::MainBuilder::Validity setOutboundWorker(kj::StringPtr value) {
    outboundWorkerFile = value;
    return true;
  }

  kj::MainBuilder::Validity setOutboundWorkerScript(kj::StringPtr value) {
    outboundWorkerScript = kj::str(value);
    return true;
  }

  kj::MainBuilder::Validity setEval(kj::StringPtr value) {
    if (value.startsWith("export ")) {
      // Full module — server mode.
      evalCode = kj::str(value);
    } else {
      // Bare code — script mode: wrap in fetch handler, run once and exit.
      scriptMode = true;
      evalCode = kj::str(
          "export default {\n"
          "  async fetch(request, env) {\n"
          "    ", value, "\n"
          "    return new Response();\n"
          "  }\n"
          "};\n");
    }
    return true;
  }

  kj::MainBuilder::Validity setScript(kj::StringPtr value) {
    scriptPath = value;
    return true;
  }

  // Make a self-request to localhost:port, print the response body, and return.
  // Used in script mode (-e without export) to trigger execution then exit.
  kj::Promise<void> selfRequest(kj::Network& network) {
    auto addr = co_await network.parseAddress(kj::str("localhost:", port));
    auto conn = co_await addr->connect();

    auto req = kj::str("GET / HTTP/1.0\r\nHost: localhost\r\n\r\n");
    co_await conn->write(req.asBytes());

    // Read headers byte-by-byte until we find \r\n\r\n.
    kj::Vector<kj::byte> headers;
    size_t contentLength = 0;
    for (;;) {
      kj::byte b;
      auto n = co_await conn->tryRead(&b, 1, 1);
      if (n == 0) co_return;
      headers.add(b);
      auto sz = headers.size();
      if (sz >= 4 &&
          headers[sz - 4] == '\r' && headers[sz - 3] == '\n' &&
          headers[sz - 2] == '\r' && headers[sz - 1] == '\n') {
        // Parse Content-Length from headers.
        auto hdr = kj::StringPtr(reinterpret_cast<char*>(headers.begin()), sz);
        {
          // Simple scan for "Content-Length: <num>"
          for (size_t i = 0; i + 16 < sz; i++) {
            auto slice = hdr.slice(i);
            if (slice.startsWith("Content-Length: "_kj) ||
                slice.startsWith("content-length: "_kj)) {
              auto numStart = i + 16;
              auto numEnd = numStart;
              while (numEnd < sz && hdr[numEnd] >= '0' && hdr[numEnd] <= '9') numEnd++;
              if (numEnd > numStart) {
                // Parse the number from the slice.
                size_t val = 0;
                for (size_t j = numStart; j < numEnd; j++) {
                  val = val * 10 + (hdr[j] - '0');
                }
                contentLength = val;
              }
              break;
            }
          }
        }
        break;
      }
    }

    // Read exactly Content-Length bytes of body.
    if (contentLength > 0) {
      auto body = kj::heapArray<kj::byte>(contentLength);
      size_t read = 0;
      while (read < contentLength) {
        auto n = co_await conn->tryRead(
            body.begin() + read, 1, contentLength - read);
        if (n == 0) break;
        read += n;
      }
      if (read > 0) {
        kj::FdOutputStream(STDOUT_FILENO).write(body.first(read));
      }
    }
  }

  kj::MainBuilder::Validity run() {
    // Resolve effective permissions.
    if (allowAll) {
      netEnabled = true;
      envAllAll = true;
      if (!fsEnabled) {
        fsEnabled = true;
        readPaths.add(kj::str("."));
        writePaths.add(kj::str("."));
      }
    }

    auto fs = kj::newDiskFilesystem();

    // Get script content from -e or from file.
    kj::String content;
    kj::String moduleName;
    KJ_IF_SOME(code, evalCode) {
      content = kj::str(code);
      moduleName = kj::str("eval.js");
      if (scriptPath != kj::none) {
        return kj::str("cannot use both -e and a script file argument");
      }
    } else KJ_IF_SOME(path, scriptPath) {
      auto fullPath = fs->getCurrentPath().evalNative(path);
      auto file = fs->getRoot().openFile(fullPath);
      content = file->readAllText();
      moduleName = kj::str(fullPath.basename()[0]);
    } else {
      return kj::str("must specify either a script file or -e '<code>'");
    }

    // Collect environment variable names.
    kj::Vector<kj::String> envVarNames;
    if (envAllAll) {
      // -E: expose all current env vars.
      for (char** env = environ; *env != nullptr; ++env) {
        kj::StringPtr entry(*env);
        KJ_IF_SOME(eqPos, entry.findFirst('=')) {
          envVarNames.add(kj::str(entry.first(eqPos)));
        }
      }
    } else if (!envKeys.empty()) {
      // --allow-env=KEY: expose only specified keys.
      for (auto& key : envKeys) {
        envVarNames.add(kj::str(key));
      }
    }
    bool envEnabled = !envVarNames.empty();

    // Check if any net rules have HTTP-level restrictions (readonly, path).
    bool hasHttpRestrictions = false;
    for (auto& rule : netRules) {
      if (rule.hasRestrictions()) { hasHttpRestrictions = true; break; }
    }

    // Load custom outbound worker if specified.
    kj::Maybe<kj::String> outboundCode;
    KJ_IF_SOME(file, outboundWorkerFile) {
      auto fullPath = fs->getCurrentPath().evalNative(file);
      auto f = fs->getRoot().openFile(fullPath);
      outboundCode = f->readAllText();
    } else KJ_IF_SOME(script, outboundWorkerScript) {
      outboundCode = kj::str(script);
    }
    bool hasCustomOutbound = outboundCode != kj::none;

    // A custom outbound worker replaces the generated gateway — it always needs
    // a backend network service, and net must be enabled for it to be useful.
    if (hasCustomOutbound && !netEnabled) {
      netEnabled = true;  // outbound worker implies network access via BACKEND
    }

    // Count services: main + internet/deny + optional gateway backend.
    uint serviceCount = 2;  // main + internet (or deny or custom outbound)
    if (hasCustomOutbound || (netEnabled && hasHttpRestrictions)) serviceCount++;  // backend

    // Count bindings.
    uint bindingCount = envVarNames.size();

    // Build the config.
    capnp::MallocMessageBuilder message;
    auto config = message.initRoot<config::Config>();

    auto services = config.initServices(serviceCount);
    uint si = 0;

    // 1. Main worker service.
    {
      auto svc = services[si++];
      svc.setName("main");

      auto worker = svc.initWorker();
      auto modules = worker.initModules(1);
      modules[0].setName(moduleName);
      modules[0].setEsModule(content);
      worker.setCompatibilityDate("2026-03-17");
      worker.initCompatibilityFlags(1).set(0, "nodejs_compat");

      if (bindingCount > 0) {
        auto bindings = worker.initBindings(bindingCount);
        uint bi = 0;
        for (auto& name : envVarNames) {
          bindings[bi].setName(name);
          bindings[bi].setFromEnvironment(name);
          bi++;
        }
      }

      if (!netEnabled) {
        worker.getGlobalOutbound().setName("internet");
      }
    }

    // 2. Internet service(s).
    //    Resolve hostnames in net rules to IP addresses for KJ's network filter.
    //    If any rules have HTTP restrictions (readonly, path), generate a gateway
    //    worker that enforces them before proxying to the real network backend.
    kj::Vector<kj::String> resolvedAllow;

    if (netEnabled && !netRules.empty()) {
      for (auto& rule : netRules) {
        auto& host = rule.host;
        // Known keywords and CIDR patterns pass through directly.
        if (host == "public" || host == "private" || host == "local" ||
            host == "network" || host == "unix" || host == "unix-abstract" ||
            host.findFirst('/') != kj::none) {
          resolvedAllow.add(kj::str(host));
        } else {
          // Treat as hostname — resolve to IPs.
          struct addrinfo hints = {};
          hints.ai_family = AF_UNSPEC;
          hints.ai_socktype = SOCK_STREAM;
          struct addrinfo* result = nullptr;
          int err = getaddrinfo(host.cStr(), nullptr, &hints, &result);
          if (err != 0) {
            context.warning(kj::str("  warning: could not resolve '", host,
                "': ", gai_strerror(err), " — skipping"));
            continue;
          }
          for (auto* rp = result; rp != nullptr; rp = rp->ai_next) {
            char buf[INET6_ADDRSTRLEN];
            if (rp->ai_family == AF_INET) {
              auto* addr = reinterpret_cast<struct sockaddr_in*>(rp->ai_addr);
              inet_ntop(AF_INET, &addr->sin_addr, buf, sizeof(buf));
              resolvedAllow.add(kj::str(buf, "/32"));
            } else if (rp->ai_family == AF_INET6) {
              auto* addr = reinterpret_cast<struct sockaddr_in6*>(rp->ai_addr);
              inet_ntop(AF_INET6, &addr->sin6_addr, buf, sizeof(buf));
              resolvedAllow.add(kj::str(buf, "/128"));
            }
          }
          freeaddrinfo(result);
        }
      }
    }

    auto initNetworkService = [&](config::Service::Builder svc, kj::StringPtr name) {
      svc.setName(name);
      auto network = svc.initNetwork();
      if (resolvedAllow.empty()) {
        network.initAllow(1).set(0, "public");
      } else {
        auto allow = network.initAllow(resolvedAllow.size());
        for (uint i = 0; i < resolvedAllow.size(); i++) {
          allow.set(i, resolvedAllow[i]);
        }
      }
      network.getTlsOptions().setTrustBrowserCas(true);
    };

    // Helper: set up an outbound worker with a BACKEND binding to the network service.
    auto initOutboundWorker = [&](config::Service::Builder svc, kj::StringPtr code) {
      svc.setName("internet");
      auto worker = svc.initWorker();
      auto modules = worker.initModules(1);
      modules[0].setName("outbound.js");
      modules[0].setEsModule(code);
      worker.setCompatibilityDate("2024-09-23");
      worker.initCompatibilityFlags(1).set(0, "nodejs_compat");
      auto bindings = worker.initBindings(1);
      bindings[0].setName("BACKEND");
      bindings[0].initService().setName("internet_backend");
    };

    if (netEnabled) {
      if (hasCustomOutbound) {
        // Custom outbound worker provided by user.
        initOutboundWorker(services[si++], KJ_ASSERT_NONNULL(outboundCode));
        initNetworkService(services[si++], "internet_backend");
      } else if (hasHttpRestrictions) {
        // Build JSON rules for the generated gateway worker.
        kj::Vector<kj::String> ruleJsonParts;
        for (auto& rule : netRules) {
          kj::Vector<kj::String> pathsJson;
          for (auto& p : rule.paths) {
            pathsJson.add(kj::str("\"", p, "\""));
          }
          auto pathsArr = KJ_MAP(p, pathsJson) -> kj::StringPtr { return p; };
          ruleJsonParts.add(kj::str(
              "{\"host\":\"", rule.host, "\""
              ",\"readonly\":", rule.readonly ? "true" : "false",
              ",\"paths\":[", kj::strArray(pathsArr, ","), "]}"));
        }
        auto rulesArr = KJ_MAP(r, ruleJsonParts) -> kj::StringPtr { return r; };
        auto rulesJson = kj::str("[", kj::strArray(rulesArr, ","), "]");

        initOutboundWorker(services[si++], kj::str(
            "const RULES = ", rulesJson, ";\n"
            "export default {\n"
            "  async fetch(request, env) {\n"
            "    const url = new URL(request.url);\n"
            "    const host = url.hostname;\n"
            "    const rule = RULES.find(r => r.host === host || r.host === '*' || r.host === 'public');\n"
            "    if (!rule) {\n"
            "      return new Response('Host not allowed: ' + host + '\\n', { status: 403 });\n"
            "    }\n"
            "    if (rule.readonly && !['GET','HEAD','OPTIONS'].includes(request.method)) {\n"
            "      return new Response('Method not allowed: ' + request.method + '\\n', { status: 405 });\n"
            "    }\n"
            "    if (rule.paths.length > 0 && !rule.paths.some(p => url.pathname.startsWith(p))) {\n"
            "      return new Response('Path not allowed: ' + url.pathname + '\\n', { status: 403 });\n"
            "    }\n"
            "    return env.BACKEND.fetch(request);\n"
            "  }\n"
            "};\n"));
        initNetworkService(services[si++], "internet_backend");
      } else {
        // No HTTP restrictions, use network service directly.
        initNetworkService(services[si++], "internet");
      }
    } else {
      // Deny-all: worker that returns 403 immediately.
      auto svc = services[si++];
      svc.setName("internet");
      auto denyWorker = svc.initWorker();
      denyWorker.setServiceWorkerScript(
          "addEventListener('fetch', event => {"
          "  event.respondWith(new Response("
          "    'Network access denied. Use --allow-net or -N to enable.\\n',"
          "    { status: 403, headers: { 'Content-Type': 'text/plain' } }"
          "  ));"
          "});");
      denyWorker.setCompatibilityDate("2024-09-23");
    }

    // Socket.
    auto sockets = config.initSockets(1);
    {
      auto socket = sockets[0];
      socket.setName("http");
      socket.setAddress(kj::str("*:", port));
      socket.initHttp();
      socket.getService().setName("main");
    }

    // Set up async I/O.
    auto io = kj::setupAsyncIo();

#if !_WIN32
    kj::UnixEventPort::captureSignal(SIGTERM);
#endif

    workerd::rust::cxx_integration::init();

    auto server = kj::heap<Server>(*fs, io.provider->getTimer(),
        kj::systemPreciseMonotonicClock(), io.provider->getNetwork(), entropySource,
        Worker::LoggingOptions(Worker::ConsoleMode::STDOUT),
        [&](kj::String error) { context.exitError(error); });

    KJ_IF_SOME(addr, inspectorAddr) {
      server->enableInspector(kj::str(addr));
    }

    server->allowExperimental();

    // Set up VFS factory to inject disk-backed directories for node:fs support.
    if (fsEnabled) {
      // Resolve all paths to absolute kj::Path objects.
      struct DiskMount {
        kj::Path absPath;
        bool writable;
      };
      kj::Vector<DiskMount> mounts;

      // Collect write paths first (so they can be merged with reads).
      kj::HashSet<kj::String> writePathSet;
      for (auto& p : writePaths) {
        auto absPath = fs->getCurrentPath().evalNative(p);
        writePathSet.insert(absPath.toString());
        mounts.add(DiskMount{kj::mv(absPath), true});
      }

      // Add read-only paths that aren't already writable.
      for (auto& p : readPaths) {
        auto absPath = fs->getCurrentPath().evalNative(p);
        if (writePathSet.find(absPath.toString()) == kj::none) {
          mounts.add(DiskMount{kj::mv(absPath), false});
        }
      }

      auto currentPath = fs->getCurrentPath().clone();
      server->setVfsFactory([&fs = *fs,
          mounts = mounts.releaseAsArray(),
          currentPath = kj::mv(currentPath)]
          (kj::Rc<workerd::Directory> bundleDir) mutable
          -> kj::Own<workerd::VirtualFileSystem> {
        auto fsMap = kj::heap<workerd::FsMap>();
        fsMap->setDefaultCwd(currentPath.clone());
        workerd::Directory::Builder builder;
        builder.addPath(fsMap->getBundlePath(), kj::mv(bundleDir));
        builder.addPath(fsMap->getTempPath(), workerd::getTmpDirectoryImpl());
        builder.addPath(fsMap->getDevPath(), workerd::getDevDirectory());

        // Mount disk-backed directories at their real paths.
        for (auto& mount : mounts) {
          kj::Maybe<kj::Own<const kj::Directory>> writableDir;
          if (mount.writable) {
            writableDir = fs.getRoot().openSubdir(mount.absPath.clone(),
                kj::WriteMode::MODIFY);
          }
          auto readableDir = fs.getRoot().openSubdir(mount.absPath.clone());
          auto diskDir = workerd::newDiskBackedDirectory(
              kj::mv(readableDir), kj::mv(writableDir));
          builder.addPath(mount.absPath.clone(), kj::mv(diskDir));
        }

        return workerd::newVirtualFileSystem(kj::mv(fsMap), builder.finish());
      });
    }

    if (!scriptMode) {
      // Print permission summary for server mode.
      context.warning(kj::str("Listening on http://localhost:", port));
      kj::Vector<kj::String> perms;
      if (netEnabled) {
        if (netRules.empty()) {
          perms.add(kj::str("net"));
        } else {
          kj::Vector<kj::String> ruleSummaries;
          for (auto& rule : netRules) {
            kj::Vector<kj::StringPtr> opts;
            if (rule.readonly) opts.add("readonly"_kj);
            for (auto& p : rule.paths) opts.add(p);
            if (opts.empty()) {
              ruleSummaries.add(kj::str(rule.host));
            } else {
              auto optStrs = KJ_MAP(o, opts) -> kj::StringPtr { return o; };
              ruleSummaries.add(kj::str(rule.host, "[", kj::strArray(optStrs, ","), "]"));
            }
          }
          auto summaries = KJ_MAP(s, ruleSummaries) -> kj::StringPtr { return s; };
          perms.add(kj::str("net(", kj::strArray(summaries, ","), ")"));
        }
      }
      if (fsEnabled) {
        kj::Vector<kj::String> fsSummary;
        for (auto& p : readPaths) {
          fsSummary.add(kj::str("r:", p));
        }
        for (auto& p : writePaths) {
          fsSummary.add(kj::str("rw:", p));
        }
        auto summaryParts = KJ_MAP(s, fsSummary) -> kj::StringPtr { return s; };
        perms.add(kj::str("fs(", kj::strArray(summaryParts, ","), ")"));
      }
      if (envEnabled) {
        if (envAllAll) {
          perms.add(kj::str("env"));
        } else {
          auto keys = KJ_MAP(k, envKeys) -> kj::StringPtr { return k; };
          perms.add(kj::str("env(", kj::strArray(keys, ","), ")"));
        }
      }
      if (perms.empty()) {
        context.warning("  Permissions: none (use -A to allow all, or --help for flag list)"_kj);
      } else {
        auto strs = KJ_MAP(p, perms) -> kj::StringPtr { return p; };
        context.warning(kj::str("  Permissions: ", kj::strArray(strs, ", ")));
      }
    }

    auto platform = jsg::defaultPlatform(0);
    WorkerdPlatform v8Platform(*platform);
    jsg::V8System v8System(v8Platform, nullptr, platform.get());

    kj::Promise<void> drainPromise = kj::NEVER_DONE;
    if (scriptMode) {
      drainPromise = selfRequest(io.provider->getNetwork());
    }
#if !_WIN32
    else {
      drainPromise = io.unixEventPort.onSignal(SIGTERM).ignoreResult();
    }
#endif

    auto promise = server->run(v8System, config.asReader(), kj::mv(drainPromise));
    promise.wait(io.waitScope);

    // Destroy server before V8System to avoid reference count assertion.
    server = nullptr;

    return true;
  }

  EntropySourceImpl entropySource;
};

}  // namespace
}  // namespace workerd::server

int main(int argc, char* argv[]) {
  kj::TopLevelProcessContext context(argv[0]);
  workerd::server::DrunMain mainObject(context);
  return kj::runMainAndExit(context, mainObject.getMain(), argc, argv);
}
