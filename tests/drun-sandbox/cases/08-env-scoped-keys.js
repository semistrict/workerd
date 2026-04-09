// Test: only allowed env keys are exposed
// Flags: --allow-env=HOME
// Expect: HOME
// Expect-not: PATH, USER
export default {
  async fetch(request, env) {
    const r = [];
    if (env.HOME) r.push("HOME");
    if (env.PATH) r.push("PATH");
    if (env.USER) r.push("USER");
    return new Response("found: " + (r.join(",") || "none"));
  }
};
