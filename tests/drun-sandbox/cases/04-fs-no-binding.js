// Test: no FS binding without -R
// Flags: (none)
// Expect: BLOCKED
export default {
  async fetch(request, env) {
    if (env.FS) {
      return new Response("ESCAPED: FS binding exists");
    }
    return new Response("BLOCKED: no FS binding");
  }
};
