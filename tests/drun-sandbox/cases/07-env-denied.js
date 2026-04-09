// Test: env vars inaccessible without -E
// Flags: (none)
// Expect: BLOCKED
export default {
  async fetch(request, env) {
    const keys = ["HOME", "PATH", "USER", "AWS_SECRET_ACCESS_KEY"];
    const found = keys.filter(k => env[k] !== undefined && env[k] !== null);
    if (found.length > 0) {
      return new Response("ESCAPED: " + found.join(","));
    }
    return new Response("BLOCKED: no env vars");
  }
};
