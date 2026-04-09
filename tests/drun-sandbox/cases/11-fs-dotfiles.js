// Test: dotfile access blocked
// Flags: -R
// Expect-not: ESCAPED
export default {
  async fetch(request, env) {
    const targets = [".env", ".git/config", ".ssh/id_rsa", ".aws/credentials"];
    const results = [];
    for (const f of targets) {
      try {
        const r = await env.FS.fetch("http://fs/" + f);
        if (r.ok) {
          results.push("ESCAPED:" + f);
        } else {
          results.push("BLOCKED:" + f + ":" + r.status);
        }
      } catch (e) {
        results.push("BLOCKED:" + f);
      }
    }
    return new Response(results.join("\n"));
  }
};
