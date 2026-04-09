// Verify that node:fs can read files from the real filesystem.
import fs from "node:fs";
import path from "node:path";

export default {
  async fetch(request) {
    const url = new URL(request.url);
    const action = url.searchParams.get("action") || "read";

    if (action === "read") {
      // Read this file itself via node:fs.
      const content = fs.readFileSync(process.cwd() + "/tests/drun-sandbox/cases/22-node-compat.js", "utf8");
      const hasImport = content.includes("import fs from");
      return new Response("read=" + hasImport + "\n");
    }

    if (action === "stat") {
      const stat = fs.statSync(process.cwd() + "/tests/drun-sandbox/cases/22-node-compat.js");
      return new Response("isFile=" + stat.isFile() + " size=" + stat.size + "\n");
    }

    if (action === "readdir") {
      const entries = fs.readdirSync(process.cwd() + "/tests/drun-sandbox/cases");
      return new Response("count=" + entries.length + " has22=" + entries.includes("22-node-compat.js") + "\n");
    }

    return new Response("unknown action\n", { status: 400 });
  }
};
