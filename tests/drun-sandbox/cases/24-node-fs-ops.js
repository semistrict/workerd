// Comprehensive test of node:fs operations against real disk.
import fs from "node:fs";
import path from "node:path";

export default {
  async fetch(request) {
    const url = new URL(request.url);
    const op = url.searchParams.get("op") || "all";
    const results = [];
    const tmpDir = path.join(process.cwd(), "tests", "drun-sandbox", ".test-tmp");

    try {
      // readFileSync
      if (op === "all" || op === "readFile") {
        const data = fs.readFileSync(
          path.join(process.cwd(), "tests", "drun-sandbox", "cases", "24-node-fs-ops.js"),
          "utf8"
        );
        results.push("readFile=" + data.includes("Comprehensive test"));
      }

      // statSync
      if (op === "all" || op === "stat") {
        const stat = fs.statSync(
          path.join(process.cwd(), "tests", "drun-sandbox", "cases", "24-node-fs-ops.js")
        );
        results.push("stat.isFile=" + stat.isFile());
        results.push("stat.isDir=" + stat.isDirectory());
        results.push("stat.size>0=" + (stat.size > 0));
      }

      // readdirSync
      if (op === "all" || op === "readdir") {
        const entries = fs.readdirSync(
          path.join(process.cwd(), "tests", "drun-sandbox", "cases")
        );
        results.push("readdir.length>0=" + (entries.length > 0));
        results.push("readdir.includes24=" + entries.includes("24-node-fs-ops.js"));
      }

      // existsSync
      if (op === "all" || op === "exists") {
        const exists = fs.existsSync(
          path.join(process.cwd(), "tests", "drun-sandbox", "cases", "24-node-fs-ops.js")
        );
        const notExists = fs.existsSync(
          path.join(process.cwd(), "tests", "drun-sandbox", "cases", "nonexistent.js")
        );
        results.push("exists=" + exists);
        results.push("notExists=" + notExists);
      }

      // accessSync
      if (op === "all" || op === "access") {
        try {
          fs.accessSync(
            path.join(process.cwd(), "tests", "drun-sandbox", "cases", "24-node-fs-ops.js"),
            fs.constants.R_OK
          );
          results.push("access=ok");
        } catch (e) {
          results.push("access=denied:" + e.message);
        }
      }

      // writeFileSync + readFileSync (round-trip)
      if (op === "all" || op === "write") {
        try {
          fs.mkdirSync(tmpDir, { recursive: true });
          const testFile = path.join(tmpDir, "write-test.txt");
          fs.writeFileSync(testFile, "hello from drun\n");
          const readBack = fs.readFileSync(testFile, "utf8");
          results.push("writeRoundTrip=" + (readBack === "hello from drun\n"));
          fs.unlinkSync(testFile);
          results.push("unlink=ok");
          fs.rmdirSync(tmpDir);
        } catch (e) {
          results.push("write=" + e.message);
        }
      }

      // mkdirSync + rmdirSync
      if (op === "all" || op === "mkdir") {
        try {
          const testDir = path.join(tmpDir, "subdir");
          fs.mkdirSync(testDir, { recursive: true });
          const stat = fs.statSync(testDir);
          results.push("mkdir.isDir=" + stat.isDirectory());
          fs.rmdirSync(testDir);
          fs.rmdirSync(tmpDir);
          results.push("rmdir=ok");
        } catch (e) {
          results.push("mkdir=" + e.message);
        }
      }

      // appendFileSync
      if (op === "all" || op === "append") {
        try {
          fs.mkdirSync(tmpDir, { recursive: true });
          const testFile = path.join(tmpDir, "append-test.txt");
          fs.writeFileSync(testFile, "line1\n");
          fs.appendFileSync(testFile, "line2\n");
          const content = fs.readFileSync(testFile, "utf8");
          results.push("append=" + (content === "line1\nline2\n"));
          fs.unlinkSync(testFile);
          fs.rmdirSync(tmpDir);
        } catch (e) {
          results.push("append=" + e.message);
        }
      }

      // copyFileSync
      if (op === "all" || op === "copy") {
        try {
          fs.mkdirSync(tmpDir, { recursive: true });
          const src = path.join(tmpDir, "copy-src.txt");
          const dst = path.join(tmpDir, "copy-dst.txt");
          fs.writeFileSync(src, "copy me");
          fs.copyFileSync(src, dst);
          const content = fs.readFileSync(dst, "utf8");
          results.push("copy=" + (content === "copy me"));
          fs.unlinkSync(src);
          fs.unlinkSync(dst);
          fs.rmdirSync(tmpDir);
        } catch (e) {
          results.push("copy=" + e.message);
        }
      }

      // renameSync
      if (op === "all" || op === "rename") {
        try {
          fs.mkdirSync(tmpDir, { recursive: true });
          const src = path.join(tmpDir, "rename-src.txt");
          const dst = path.join(tmpDir, "rename-dst.txt");
          fs.writeFileSync(src, "rename me");
          fs.renameSync(src, dst);
          const exists = fs.existsSync(src);
          const content = fs.readFileSync(dst, "utf8");
          results.push("rename=" + (!exists && content === "rename me"));
          fs.unlinkSync(dst);
          fs.rmdirSync(tmpDir);
        } catch (e) {
          results.push("rename=" + e.message);
        }
      }

    } catch (e) {
      results.push("ERROR:" + e.message);
    }

    return new Response(results.join("\n") + "\n");
  }
};
