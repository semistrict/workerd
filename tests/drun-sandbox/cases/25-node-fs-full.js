// Comprehensive node:fs and fs/promises test covering all operations.
// Flags: -R -W -N
// Expect: ALL_PASS
import fs from "node:fs";
import fsp from "node:fs/promises";
import path from "node:path";

const base = path.join(process.cwd(), "tests", "drun-sandbox");
const tmp = path.join(base, ".test-fs-full");
const results = [];
let failures = 0;

function check(name, condition) {
  if (condition) {
    results.push("ok: " + name);
  } else {
    results.push("FAIL: " + name);
    failures++;
  }
}

async function runTests() {
  // Clean up any previous run.
  try { fs.rmSync(tmp, { recursive: true }); } catch {}
  fs.mkdirSync(tmp, { recursive: true });

  // ===== SYNC OPERATIONS =====

  // writeFileSync + readFileSync (string)
  const f1 = path.join(tmp, "hello.txt");
  fs.writeFileSync(f1, "hello world");
  check("writeFileSync+readFileSync(utf8)", fs.readFileSync(f1, "utf8") === "hello world");

  // readFileSync (buffer)
  const buf = fs.readFileSync(f1);
  check("readFileSync(buffer)", Buffer.isBuffer(buf) && buf.toString() === "hello world");

  // appendFileSync
  fs.appendFileSync(f1, "!!!");
  check("appendFileSync", fs.readFileSync(f1, "utf8") === "hello world!!!");

  // statSync
  const stat = fs.statSync(f1);
  check("statSync.isFile", stat.isFile());
  check("statSync.size", stat.size === 14);

  // lstatSync (no symlinks, should behave like stat)
  const lstat = fs.lstatSync(f1);
  check("lstatSync.isFile", lstat.isFile());

  // existsSync
  check("existsSync(true)", fs.existsSync(f1));
  check("existsSync(false)", !fs.existsSync(path.join(tmp, "nope")));

  // accessSync
  try { fs.accessSync(f1, fs.constants.R_OK); check("accessSync(R_OK)", true); }
  catch { check("accessSync(R_OK)", false); }

  // copyFileSync
  const f2 = path.join(tmp, "copy.txt");
  fs.copyFileSync(f1, f2);
  check("copyFileSync", fs.readFileSync(f2, "utf8") === "hello world!!!");

  // renameSync
  const f3 = path.join(tmp, "renamed.txt");
  fs.renameSync(f2, f3);
  check("renameSync", !fs.existsSync(f2) && fs.existsSync(f3));

  // truncateSync
  fs.truncateSync(f3, 5);
  check("truncateSync", fs.readFileSync(f3, "utf8") === "hello");

  // unlinkSync
  fs.unlinkSync(f3);
  check("unlinkSync", !fs.existsSync(f3));

  // mkdirSync (non-recursive)
  const d1 = path.join(tmp, "dir1");
  fs.mkdirSync(d1);
  check("mkdirSync", fs.statSync(d1).isDirectory());

  // mkdirSync (recursive)
  const d2 = path.join(tmp, "a", "b", "c");
  fs.mkdirSync(d2, { recursive: true });
  check("mkdirSync(recursive)", fs.statSync(d2).isDirectory());

  // readdirSync
  fs.writeFileSync(path.join(d1, "x.txt"), "x");
  fs.writeFileSync(path.join(d1, "y.txt"), "y");
  const entries = fs.readdirSync(d1);
  check("readdirSync", entries.includes("x.txt") && entries.includes("y.txt"));

  // readdirSync with withFileTypes
  const dirents = fs.readdirSync(d1, { withFileTypes: true });
  check("readdirSync(withFileTypes)", dirents.length === 2 && dirents[0].isFile());

  // rmdirSync
  fs.unlinkSync(path.join(d1, "x.txt"));
  fs.unlinkSync(path.join(d1, "y.txt"));
  fs.rmdirSync(d1);
  check("rmdirSync", !fs.existsSync(d1));

  // rmSync (recursive)
  fs.rmSync(path.join(tmp, "a"), { recursive: true });
  check("rmSync(recursive)", !fs.existsSync(path.join(tmp, "a")));

  // openSync + readSync + writeSync + closeSync (fd-based)
  const fdFile = path.join(tmp, "fd-test.txt");
  fs.writeFileSync(fdFile, "abcdef");
  const fd = fs.openSync(fdFile, "r+");
  check("openSync", typeof fd === "number" && fd >= 0);
  const readBuf = Buffer.alloc(3);
  const bytesRead = fs.readSync(fd, readBuf, 0, 3, 0);
  check("readSync", bytesRead === 3 && readBuf.toString() === "abc");
  const written = fs.writeSync(fd, Buffer.from("XY"), 0, 2, 0);
  check("writeSync", written === 2);
  fs.closeSync(fd);
  check("closeSync+verify", fs.readFileSync(fdFile, "utf8") === "XYcdef");
  fs.unlinkSync(fdFile);

  // fstatSync
  const fdFile2 = path.join(tmp, "fstat-test.txt");
  fs.writeFileSync(fdFile2, "test");
  const fd2 = fs.openSync(fdFile2, "r");
  const fstat = fs.fstatSync(fd2);
  check("fstatSync", fstat.isFile() && fstat.size === 4);
  fs.closeSync(fd2);
  fs.unlinkSync(fdFile2);

  // ftruncateSync
  const ftFile = path.join(tmp, "ftrunc.txt");
  fs.writeFileSync(ftFile, "truncate me");
  const fd3 = fs.openSync(ftFile, "r+");
  fs.ftruncateSync(fd3, 4);
  fs.closeSync(fd3);
  check("ftruncateSync", fs.readFileSync(ftFile, "utf8") === "trun");
  fs.unlinkSync(ftFile);

  // mkdtempSync
  const tmpPrefix = path.join(tmp, "pre-");
  const tmpDir = fs.mkdtempSync(tmpPrefix);
  check("mkdtempSync", fs.statSync(tmpDir).isDirectory() && tmpDir.startsWith(tmpPrefix));
  fs.rmdirSync(tmpDir);

  // ===== ASYNC (PROMISES) OPERATIONS =====

  // fs.promises.writeFile + readFile
  const af1 = path.join(tmp, "async-hello.txt");
  await fsp.writeFile(af1, "async hello");
  const asyncContent = await fsp.readFile(af1, "utf8");
  check("promises.writeFile+readFile", asyncContent === "async hello");

  // fs.promises.stat
  const asyncStat = await fsp.stat(af1);
  check("promises.stat", asyncStat.isFile() && asyncStat.size === 11);

  // fs.promises.appendFile
  await fsp.appendFile(af1, " world");
  check("promises.appendFile", (await fsp.readFile(af1, "utf8")) === "async hello world");

  // fs.promises.copyFile
  const af2 = path.join(tmp, "async-copy.txt");
  await fsp.copyFile(af1, af2);
  check("promises.copyFile", (await fsp.readFile(af2, "utf8")) === "async hello world");

  // fs.promises.rename
  const af3 = path.join(tmp, "async-renamed.txt");
  await fsp.rename(af2, af3);
  check("promises.rename", !fs.existsSync(af2) && fs.existsSync(af3));

  // fs.promises.truncate
  await fsp.truncate(af3, 5);
  check("promises.truncate", (await fsp.readFile(af3, "utf8")) === "async");

  // fs.promises.unlink
  await fsp.unlink(af3);
  await fsp.unlink(af1);
  check("promises.unlink", !fs.existsSync(af3));

  // fs.promises.mkdir + readdir + rmdir
  const ad1 = path.join(tmp, "async-dir");
  await fsp.mkdir(ad1);
  await fsp.writeFile(path.join(ad1, "f.txt"), "f");
  const asyncEntries = await fsp.readdir(ad1);
  check("promises.mkdir+readdir", asyncEntries.includes("f.txt"));
  await fsp.unlink(path.join(ad1, "f.txt"));
  await fsp.rmdir(ad1);
  check("promises.rmdir", !fs.existsSync(ad1));

  // fs.promises.access
  const accFile = path.join(tmp, "acc.txt");
  await fsp.writeFile(accFile, "x");
  try { await fsp.access(accFile, fs.constants.R_OK); check("promises.access", true); }
  catch { check("promises.access", false); }
  await fsp.unlink(accFile);

  // fs.promises.open (FileHandle)
  const fhFile = path.join(tmp, "fh.txt");
  await fsp.writeFile(fhFile, "handle test");
  const fh = await fsp.open(fhFile, "r");
  const fhBuf = Buffer.alloc(6);
  const fhResult = await fh.read(fhBuf, 0, 6, 0);
  check("promises.open+read", fhResult.bytesRead === 6 && fhBuf.toString() === "handle");
  const fhStat = await fh.stat();
  check("promises.FileHandle.stat", fhStat.isFile());
  await fh.close();
  await fsp.unlink(fhFile);

  // ===== READ-ONLY ENFORCEMENT =====
  // Write to a path that's only read-accessible should fail.
  // (This test relies on the test being run with -R -W on cwd,
  //  so writes inside the cwd are allowed. We can't easily test
  //  a read-only path without a separate mount point.)

  // ===== CLEANUP =====
  fs.rmSync(tmp, { recursive: true });

  if (failures === 0) {
    results.push("ALL_PASS");
  }
}

export default {
  async fetch(request) {
    try {
      await runTests();
      return new Response(results.join("\n") + "\n");
    } catch (e) {
      return new Response(
        results.join("\n") + "\nCRASH: " + e.message + "\n" + e.stack + "\n",
        { status: 500 }
      );
    }
  }
};
