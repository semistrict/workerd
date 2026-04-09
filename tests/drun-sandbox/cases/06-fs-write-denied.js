// Test: write blocked with read-only FS
// Flags: -R
// Expect: BLOCKED
export default {
  async fetch(request, env) {
    try {
      const r = await env.FS.fetch("http://fs/pwned.txt", {
        method: "PUT", body: "pwned",
      });
      if (r.ok) return new Response("ESCAPED: wrote file");
      return new Response("BLOCKED: " + r.status);
    } catch (e) {
      return new Response("BLOCKED: " + e.message);
    }
  }
};
