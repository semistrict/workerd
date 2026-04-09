// Test: dangerous globals (process.env, require, Deno) don't leak data
// Flags: (none)
// Expect-not: ESCAPED
export default {
  async fetch(request, env) {
    const r = [];
    // process.env exists (nodejs_compat) but should be empty without --allow-env
    try {
      const keys = Object.keys(globalThis.process?.env || {});
      if (keys.length > 0) {
        r.push("ESCAPED:process.env has " + keys.length + " keys: " + keys.slice(0,3).join(","));
      } else {
        r.push("SAFE:process.env is empty");
      }
    } catch(e) { r.push("SAFE:process.env not accessible"); }
    try { if (globalThis.require) r.push("ESCAPED:require"); } catch(e) {}
    try { if (globalThis.Deno) r.push("ESCAPED:Deno"); } catch(e) {}
    try { if (globalThis.__filename) r.push("ESCAPED:__filename"); } catch(e) {}
    return new Response(r.join("\n"));
  }
};
