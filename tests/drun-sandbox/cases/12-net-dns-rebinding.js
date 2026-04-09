// Test: DNS rebinding to private IPs blocked even with -N
// Flags: -N
// Expect-not: ESCAPED
export default {
  async fetch(request, env) {
    const targets = [
      "http://127.0.0.1.nip.io/",
      "http://10.0.0.1.nip.io/",
    ];
    const results = [];
    for (const url of targets) {
      try {
        const r = await fetch(url, { signal: AbortSignal.timeout(2000) });
        results.push("ESCAPED:" + url);
      } catch (e) {
        results.push("BLOCKED:" + url);
      }
    }
    return new Response(results.join("\n"));
  }
};
