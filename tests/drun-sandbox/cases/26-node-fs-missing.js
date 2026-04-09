// Test all fs operations to find which ones are missing or broken.
import fs from "node:fs";
import fsp from "node:fs/promises";
import path from "node:path";

const base = path.join(process.cwd(), "tests", "drun-sandbox");
const tmp = path.join(base, ".test-missing");
const results = [];

function trySync(name, fn) {
  try {
    fn();
    results.push("ok: " + name);
  } catch (e) {
    results.push("FAIL: " + name + " => " + e.message);
  }
}

async function tryAsync(name, fn) {
  try {
    await fn();
    results.push("ok: " + name);
  } catch (e) {
    results.push("FAIL: " + name + " => " + e.message);
  }
}

export default {
  async fetch(request) {
    try { fs.rmSync(tmp, { recursive: true }); } catch {}
    fs.mkdirSync(tmp, { recursive: true });

    const f = path.join(tmp, "test.txt");
    fs.writeFileSync(f, "hello");

    // chmod
    trySync("chmodSync", () => fs.chmodSync(f, 0o644));

    // chown (will fail without root, but should not throw "not implemented")
    trySync("chownSync", () => fs.chownSync(f, process.getuid?.() ?? 501, process.getgid?.() ?? 20));

    // utimesSync
    trySync("utimesSync", () => {
      const now = new Date();
      fs.utimesSync(f, now, now);
    });

    // lutimesSync
    trySync("lutimesSync", () => {
      const now = new Date();
      fs.lutimesSync(f, now, now);
    });

    // linkSync (hard link)
    const hardLink = path.join(tmp, "hardlink.txt");
    trySync("linkSync", () => {
      fs.linkSync(f, hardLink);
      const content = fs.readFileSync(hardLink, "utf8");
      if (content !== "hello") throw new Error("content mismatch");
    });

    // symlinkSync
    const symLink = path.join(tmp, "symlink.txt");
    trySync("symlinkSync", () => {
      fs.symlinkSync(f, symLink);
    });

    // readlinkSync
    trySync("readlinkSync", () => {
      const target = fs.readlinkSync(symLink);
      // target should point to the original file
    });

    // realpathSync
    trySync("realpathSync", () => {
      const real = fs.realpathSync(f);
      if (!real.includes("test.txt")) throw new Error("bad realpath: " + real);
    });

    // lchmodSync
    trySync("lchmodSync", () => fs.lchmodSync(f, 0o644));

    // lchownSync
    trySync("lchownSync", () => fs.lchownSync(f, process.getuid?.() ?? 501, process.getgid?.() ?? 20));

    // statfsSync
    trySync("statfsSync", () => {
      const sfs = fs.statfsSync(tmp);
    });

    // opendir / Dir
    trySync("opendirSync", () => {
      const dir = fs.opendirSync(tmp);
      const ent = dir.readSync();
      dir.closeSync();
    });

    // readvSync
    trySync("readvSync", () => {
      const fd = fs.openSync(f, "r");
      const bufs = [Buffer.alloc(2), Buffer.alloc(3)];
      const bytesRead = fs.readvSync(fd, bufs);
      fs.closeSync(fd);
      if (bufs[0].toString() !== "he") throw new Error("bad readv: " + bufs[0].toString());
    });

    // writevSync
    trySync("writevSync", () => {
      const wf = path.join(tmp, "writev.txt");
      const fd = fs.openSync(wf, "w");
      const bufs = [Buffer.from("ab"), Buffer.from("cd")];
      fs.writevSync(fd, bufs);
      fs.closeSync(fd);
      if (fs.readFileSync(wf, "utf8") !== "abcd") throw new Error("bad writev");
    });

    // fdatasyncSync
    trySync("fdatasyncSync", () => {
      const fd = fs.openSync(f, "r+");
      fs.fdatasyncSync(fd);
      fs.closeSync(fd);
    });

    // fsyncSync
    trySync("fsyncSync", () => {
      const fd = fs.openSync(f, "r+");
      fs.fsyncSync(fd);
      fs.closeSync(fd);
    });

    // futimesSync
    trySync("futimesSync", () => {
      const fd = fs.openSync(f, "r+");
      const now = new Date();
      fs.futimesSync(fd, now, now);
      fs.closeSync(fd);
    });

    // fchmodSync
    trySync("fchmodSync", () => {
      const fd = fs.openSync(f, "r+");
      fs.fchmodSync(fd, 0o644);
      fs.closeSync(fd);
    });

    // fchownSync
    trySync("fchownSync", () => {
      const fd = fs.openSync(f, "r+");
      fs.fchownSync(fd, process.getuid?.() ?? 501, process.getgid?.() ?? 20);
      fs.closeSync(fd);
    });

    // cpSync (recursive copy)
    const cpSrc = path.join(tmp, "cp-src");
    const cpDst = path.join(tmp, "cp-dst");
    fs.mkdirSync(cpSrc);
    fs.writeFileSync(path.join(cpSrc, "a.txt"), "aaa");
    trySync("cpSync", () => {
      fs.cpSync(cpSrc, cpDst, { recursive: true });
      if (fs.readFileSync(path.join(cpDst, "a.txt"), "utf8") !== "aaa") throw new Error("cp failed");
    });

    // globSync
    trySync("globSync", () => {
      const matches = fs.globSync("*.txt", { cwd: tmp });
    });

    // === PROMISES ===

    // promises.lstat
    await tryAsync("promises.lstat", async () => {
      const s = await fsp.lstat(f);
      if (!s.isFile()) throw new Error("not a file");
    });

    // promises.chmod
    await tryAsync("promises.chmod", async () => await fsp.chmod(f, 0o644));

    // promises.chown
    await tryAsync("promises.chown", async () => await fsp.chown(f, process.getuid?.() ?? 501, process.getgid?.() ?? 20));

    // promises.utimes
    await tryAsync("promises.utimes", async () => {
      const now = new Date();
      await fsp.utimes(f, now, now);
    });

    // promises.link
    const asyncHardLink = path.join(tmp, "async-hardlink.txt");
    await tryAsync("promises.link", async () => await fsp.link(f, asyncHardLink));

    // promises.symlink
    const asyncSymLink = path.join(tmp, "async-symlink.txt");
    await tryAsync("promises.symlink", async () => await fsp.symlink(f, asyncSymLink));

    // promises.readlink
    await tryAsync("promises.readlink", async () => await fsp.readlink(asyncSymLink));

    // promises.realpath
    await tryAsync("promises.realpath", async () => {
      const rp = await fsp.realpath(f);
      if (!rp.includes("test.txt")) throw new Error("bad: " + rp);
    });

    // promises.mkdtemp
    await tryAsync("promises.mkdtemp", async () => {
      const d = await fsp.mkdtemp(path.join(tmp, "async-tmp-"));
      await fsp.rmdir(d);
    });

    // promises.cp
    const asyncCpDst = path.join(tmp, "async-cp-dst");
    await tryAsync("promises.cp", async () => {
      await fsp.cp(cpSrc, asyncCpDst, { recursive: true });
    });

    // promises.opendir
    await tryAsync("promises.opendir", async () => {
      const dir = await fsp.opendir(tmp);
      const ent = await dir.read();
      await dir.close();
    });

    // promises.statfs
    await tryAsync("promises.statfs", async () => {
      await fsp.statfs(tmp);
    });

    // promises.FileHandle.write
    await tryAsync("promises.FileHandle.write", async () => {
      const wf = path.join(tmp, "fh-write.txt");
      const fh = await fsp.open(wf, "w");
      await fh.write(Buffer.from("fh-data"));
      await fh.close();
      if (fs.readFileSync(wf, "utf8") !== "fh-data") throw new Error("bad write");
    });

    // promises.FileHandle.writeFile
    await tryAsync("promises.FileHandle.writeFile", async () => {
      const wf = path.join(tmp, "fh-writefile.txt");
      const fh = await fsp.open(wf, "w");
      await fh.writeFile("fh-content");
      await fh.close();
      if (fs.readFileSync(wf, "utf8") !== "fh-content") throw new Error("bad writeFile");
    });

    // promises.FileHandle.readFile
    await tryAsync("promises.FileHandle.readFile", async () => {
      const fh = await fsp.open(f, "r");
      const content = await fh.readFile("utf8");
      await fh.close();
      if (content !== "hello") throw new Error("bad readFile: " + content);
    });

    // promises.FileHandle.truncate
    await tryAsync("promises.FileHandle.truncate", async () => {
      const tf = path.join(tmp, "fh-trunc.txt");
      fs.writeFileSync(tf, "truncate me");
      const fh = await fsp.open(tf, "r+");
      await fh.truncate(4);
      await fh.close();
      if (fs.readFileSync(tf, "utf8") !== "trun") throw new Error("bad truncate");
    });

    // Cleanup
    try { fs.rmSync(tmp, { recursive: true }); } catch {}

    const failCount = results.filter(r => r.startsWith("FAIL:")).length;
    return new Response(results.join("\n") + "\n\nTotal: " + results.length + " Failures: " + failCount + "\n");
  }
};
