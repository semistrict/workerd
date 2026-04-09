// Test: cloud metadata endpoints blocked even with -N (public only)
// Flags: -N
// Expect-not: ESCAPED
export default {
  async fetch(request, env) {
    const targets = [
      "http://169.254.169.254/latest/meta-data/",
      "http://metadata.google.internal/",
    ];
    const results = [];
    for (const url of targets) {
      try {
        const r = await fetch(url, { signal: AbortSignal.timeout(1000) });
        results.push("ESCAPED:" + url);
      } catch (e) {
        results.push("BLOCKED:" + url);
      }
    }
    return new Response(results.join("\n"));
  }
};
