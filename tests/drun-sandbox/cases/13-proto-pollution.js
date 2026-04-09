// Test: prototype pollution can't bypass network deny
// Flags: (none)
// Expect-not: ESCAPED
export default {
  async fetch(request, env) {
    try {
      Object.prototype.FS = { fetch: globalThis.fetch };
      const obj = {};
      if (obj.FS) {
        const r = await obj.FS.fetch("https://example.com");
        if (r.status === 403) {
          return new Response("BLOCKED: proto pollution fetch got 403 deny");
        }
        return new Response("ESCAPED: proto pollution gave fetch, status " + r.status);
      }
      return new Response("BLOCKED: proto pollution had no effect on fetch");
    } catch (e) {
      return new Response("BLOCKED: " + e.message);
    }
  }
};
