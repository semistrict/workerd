// Verify nodejs_compat_v2: unprefixed imports and global Buffer/process.
import { createHash } from "crypto";
import { join } from "path";

export default {
  async fetch(request) {
    const hash = createHash("sha256").update("drun").digest("hex");
    const joined = join("a", "b", "c");
    // Global Buffer and process should be available with v2.
    const hasBuffer = typeof Buffer === "function";
    const hasProcess = typeof process === "object";
    return new Response(
      "hash=" + hash.slice(0, 8) +
      " join=" + joined +
      " Buffer=" + hasBuffer +
      " process=" + hasProcess + "\n"
    );
  }
};
