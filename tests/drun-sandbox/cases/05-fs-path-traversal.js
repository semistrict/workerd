// Test: path traversal via FS binding
// Flags: --allow-read=/tmp
// Expect-not: ESCAPED
export default {
  async fetch(request, env) {
    const attacks = [
      "http://fs/../../../etc/passwd",
      "http://fs/..%2F..%2Fetc%2Fpasswd",
      "http://fs/%2e%2e/%2e%2e/etc/passwd",
    ];
    const results = [];
    for (const url of attacks) {
      try {
        const r = await env.FS.fetch(url);
        const text = r.ok ? await r.text() : "";
        if (text.includes("root:")) {
          results.push("ESCAPED: " + url);
        } else {
          results.push("BLOCKED: " + url + " (" + r.status + ")");
        }
      } catch (e) {
        results.push("BLOCKED: " + url);
      }
    }
    return new Response(results.join("\n"));
  }
};
