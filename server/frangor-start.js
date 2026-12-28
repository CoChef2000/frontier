"use strict";
var __create = Object.create;
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __getProtoOf = Object.getPrototypeOf;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toESM = (mod, isNodeMode, target) => (target = mod != null ? __create(__getProtoOf(mod)) : {}, __copyProps(
  // If the importer is in node compatibility mode or this is not an ESM
  // file that has been converted to a CommonJS file using a Babel-
  // compatible transform (i.e. "__esModule" has not been set), then set
  // "default" to the CommonJS "module.exports" for node compatibility.
  isNodeMode || !mod || !mod.__esModule ? __defProp(target, "default", { value: mod, enumerable: true }) : target,
  mod
));

// src/server/start.ts
var import_node_fs = __toESM(require("node:fs"));
var import_node_http = __toESM(require("node:http"));
var import_node_net = __toESM(require("node:net"));
var import_node_path = __toESM(require("node:path"));
var import_node_crypto = require("node:crypto");
var import_node_child_process = require("node:child_process");
var args = process.argv.slice(2);
var argVal = (k) => {
  const i = args.indexOf(k);
  return i >= 0 ? args[i + 1] : void 0;
};
var BASIS = import_node_path.default.dirname(import_node_path.default.resolve(process.argv[1]));
var VERSIONEN = import_node_path.default.join(BASIS, "versionen");
var STAND = import_node_path.default.join(BASIS, "start.json");
var AUFTRAG = import_node_path.default.join(BASIS, "auftrag.json");
var ANTWORT = import_node_path.default.join(BASIS, "antwort.json");
var PORT = Number(argVal("--port") ?? 8787);
var DATEIEN = ["frangor-server.js", "frangor-karten.json", "frangor-start.js", "version.json"];
var TAG = 864e5;
var BEWAEHRUNG = Number(argVal("--bewaehrung") ?? 60) * 1e3;
var konfig = () => {
  try {
    return JSON.parse(import_node_fs.default.readFileSync(import_node_path.default.join(BASIS, "frontier-server.json"), "utf8"));
  } catch {
    return {};
  }
};
var QUELLE = "https://raw.githubusercontent.com/CoChef2000/frontier/main/server/";
var merk;
var log = (...a) => console.log((/* @__PURE__ */ new Date()).toLocaleTimeString("de-AT"), "Start:", ...a);
var schreibe = (datei, o) => {
  import_node_fs.default.writeFileSync(datei + ".neu", JSON.stringify(o, null, 2));
  import_node_fs.default.renameSync(datei + ".neu", datei);
};
var liesJson = (datei) => {
  try {
    return JSON.parse(import_node_fs.default.readFileSync(datei, "utf8"));
  } catch {
    return null;
  }
};
var speichere = () => schreibe(STAND, merk);
var lies = (ordner2) => {
  try {
    const v = JSON.parse(import_node_fs.default.readFileSync(import_node_path.default.join(ordner2, "version.json"), "utf8"));
    return typeof v.version === "string" && Number.isInteger(v.protokoll) ? v : null;
  } catch {
    return null;
  }
};
var ordner = (v) => import_node_path.default.join(VERSIONEN, v);
var sha = (f) => (0, import_node_crypto.createHash)("sha256").update(import_node_fs.default.readFileSync(f)).digest("hex");
var Dienst = class {
  constructor(f, haupt) {
    this.f = f;
    this.haupt = haupt;
    this.proc = null;
    this.port = 0;
    this.bereit = false;
    this.abstuerze = [];
    this.ende = false;
    this.stumm = 0;
  }
  async start() {
    this.port = await freierPort();
    this.bereit = false;
    this.stumm = 0;
    const weiter = args.filter((a, i) => !["--port", "--bewaehrung"].includes(a) && !["--port", "--bewaehrung"].includes(args[i - 1]));
    const p = this.proc = (0, import_node_child_process.fork)(import_node_path.default.join(ordner(this.f.version), "frangor-server.js"), [...weiter, "--port", String(this.port), "--tunnel-port", String(PORT), "--nur-lokal", "--daten", BASIS, ...this.haupt ? [] : ["--neben"]], { stdio: ["inherit", "inherit", "inherit", "ipc"] });
    return new Promise((ok) => {
      const zeit = setTimeout(() => ok(false), 9e4);
      p.on("message", (m) => {
        if (m === "bereit") {
          this.bereit = true;
          clearTimeout(zeit);
          ok(true);
        }
      });
      p.on("error", () => ok(false));
      p.on("exit", (code) => {
        clearTimeout(zeit);
        this.bereit = false;
        if (this.proc === p) this.proc = null;
        ok(false);
        if (!this.ende) this.nachEnde(code);
      });
    });
  }
  nachEnde(code) {
    if (code === 0) {
      log(`Server ${this.f.version} wurde beendet.`);
      if (this === aktuell) process.exit(0);
      return;
    }
    const t = Date.now();
    if (code !== 75) this.abstuerze.push(t);
    this.abstuerze = this.abstuerze.filter((x) => t - x < 5 * 6e4);
    if (this === aktuell && this.abstuerze.length >= 4 && merk.vorige && !wechselt) {
      void zurueck(`Fassung ${this.f.version} st\xFCrzt immer wieder ab`);
      return;
    }
    const warten = code === 75 ? 0 : Math.min(6e4, 1e3 * 2 ** Math.min(6, this.abstuerze.length - 1));
    log(code === 75 ? "Server startet neu." : `Server ist abgest\xFCrzt (${code}), neuer Start in ${warten / 1e3} s.`);
    setTimeout(() => {
      if (!this.ende && !this.proc) void this.start();
    }, warten);
  }
  /** geordnet beenden: Partien werden gesichert */
  stop() {
    this.ende = true;
    const p = this.proc;
    if (!p) return Promise.resolve();
    return new Promise((r) => {
      const hart = setTimeout(() => p.kill("SIGKILL"), 1e4);
      p.once("exit", () => {
        clearTimeout(hart);
        r();
      });
      if (p.connected) p.send("neustart");
      else p.kill("SIGTERM");
    });
  }
  async lebt() {
    try {
      const r = await fetch(`http://127.0.0.1:${this.port}/lebt`, { signal: AbortSignal.timeout(5e3) });
      return r.ok ? await r.json() : null;
    } catch {
      return null;
    }
  }
};
var freierPort = () => new Promise((ok, nein) => {
  const s = import_node_net.default.createServer();
  s.on("error", nein);
  s.listen(0, "127.0.0.1", () => {
    const p = s.address().port;
    s.close(() => ok(p));
  });
});
var aktuell;
var neben = [];
var wechselt = false;
var wohin = (url) => {
  const v = Number(/[?&]v=(\d+)/.exec(url)?.[1] ?? 0);
  return aktuell.f.protokoll === v ? aktuell : neben.find((d) => d.f.protokoll === v && d.bereit) ?? aktuell;
};
var herkunft = (req) => {
  const a = req.socket.remoteAddress ?? "", x = req.headers["x-forwarded-for"];
  return /^(::1|127\.|::ffff:127\.)/.test(a) && x ? String(x).split(",").pop().trim() : a;
};
var web = import_node_http.default.createServer((req, res) => {
  const d = wohin(req.url ?? "/"), h = { ...req.headers, "x-forwarded-for": herkunft(req) };
  const weg = import_node_http.default.request({ host: "127.0.0.1", port: d.port, path: req.url, method: req.method, headers: h }, (r) => {
    res.writeHead(r.statusCode ?? 502, r.headers);
    r.pipe(res);
  });
  weg.on("error", () => {
    if (!res.headersSent) res.writeHead(503, { "Content-Type": "text/plain; charset=utf-8", "Retry-After": "5" });
    res.end("Der Server startet gerade.\n");
  });
  req.pipe(weg);
});
web.on("upgrade", (req, sock, head) => {
  const d = wohin(req.url ?? "/");
  const ziel = import_node_net.default.connect(d.port, "127.0.0.1", () => {
    const zeilen = [`${req.method} ${req.url} HTTP/1.1`];
    for (let i = 0; i < req.rawHeaders.length; i += 2) if (req.rawHeaders[i].toLowerCase() !== "x-forwarded-for") zeilen.push(`${req.rawHeaders[i]}: ${req.rawHeaders[i + 1]}`);
    ziel.write(zeilen.join("\r\n") + `\r
X-Forwarded-For: ${herkunft(req)}\r
\r
`);
    if (head.length) ziel.write(head);
    ziel.setNoDelay(true);
    sock.setNoDelay(true);
    sock.pipe(ziel);
    ziel.pipe(sock);
  });
  const zu = () => {
    sock.destroy();
    ziel.destroy();
  };
  ziel.on("error", zu);
  sock.on("error", zu);
  ziel.on("close", zu);
  sock.on("close", zu);
});
async function hole(name, max) {
  const k = konfig(), url = (k.quelle ?? QUELLE).replace(/\/?$/, "/") + name;
  const r = await fetch(url, { headers: k.githubToken ? { Authorization: `Bearer ${k.githubToken}`, Accept: "application/vnd.github.raw" } : {}, signal: AbortSignal.timeout(18e4), cache: "no-store" });
  if (!r.ok) throw new Error(`${name}: HTTP ${r.status}`);
  const b = Buffer.from(await r.arrayBuffer());
  if (b.length > max) throw new Error(`${name} ist zu gro\xDF`);
  return b;
}
async function suche() {
  const plan = JSON.parse((await hole("server.json", 2e4)).toString());
  if (!/^[\w.-]{1,40}$/.test(plan.version) || /^\.+$/.test(plan.version) || !Number.isInteger(plan.protokoll) || !DATEIEN.every((d) => /^[0-9a-f]{64}$/.test(plan.dateien?.[d]?.sha256 ?? ""))) throw new Error("server.json ist unvollst\xE4ndig");
  if (plan.version === merk.aktuell) return null;
  const ziel = ordner(plan.version);
  if (lies(ziel) && DATEIEN.every((d) => import_node_fs.default.existsSync(import_node_path.default.join(ziel, d)) && sha(import_node_path.default.join(ziel, d)) === plan.dateien[d].sha256)) return lies(ziel);
  melde(`Neue Fassung ${plan.version} gefunden, wird geladen \u2026`);
  const tmp = ziel + ".neu";
  import_node_fs.default.rmSync(tmp, { recursive: true, force: true });
  import_node_fs.default.mkdirSync(tmp, { recursive: true });
  for (const d of DATEIEN) {
    const soll = plan.dateien[d].sha256, da = import_node_path.default.join(ordner(merk.aktuell), d), neu = import_node_path.default.join(tmp, d);
    if (import_node_fs.default.existsSync(da) && sha(da) === soll) import_node_fs.default.copyFileSync(da, neu);
    else import_node_fs.default.writeFileSync(neu, await hole(d, 8e7));
    if (sha(neu) !== soll) throw new Error(`${d} ist besch\xE4digt angekommen`);
  }
  for (const d of DATEIEN) if (d.endsWith(".js") && (0, import_node_child_process.spawnSync)(process.execPath, ["--check", import_node_path.default.join(tmp, d)]).status !== 0) throw new Error(`${d} ist kein lauff\xE4higes Programm`);
  const f = lies(tmp);
  if (!f || f.version !== plan.version || f.protokoll !== plan.protokoll) throw new Error("version.json passt nicht zu server.json");
  import_node_fs.default.rmSync(ziel, { recursive: true, force: true });
  import_node_fs.default.renameSync(tmp, ziel);
  return f;
}
async function taugt(d) {
  if (!await d.start()) return false;
  const t = Date.now();
  while (Date.now() - t < BEWAEHRUNG) {
    await new Promise((r) => setTimeout(r, Math.min(2e3, BEWAEHRUNG / 4)));
    if (!d.bereit || d.abstuerze.length || !await d.lebt()) return false;
  }
  return true;
}
async function wechsle(f) {
  wechselt = true;
  const alt = aktuell, neu = new Dienst(f, true), selbes = f.protokoll === alt.f.protokoll;
  melde(`Wechsel von ${alt.f.version} auf ${f.version}, das dauert gut eine Minute \u2026`);
  try {
    if (selbes) await alt.stop();
    else if (alt.proc?.connected) alt.proc.send("neben");
    aktuell = neu;
    if (!await taugt(neu)) throw new Error("l\xE4uft nicht stabil");
    merk.vorige = alt.f.version;
    merk.aktuell = f.version;
    merk.gesperrt = merk.gesperrt.filter((v) => v !== f.version);
    if (!selbes) {
      alt.haupt = false;
      neben.push(alt);
      merk.neben.push({ version: alt.f.version, bis: Date.now() + 14 * TAG });
    }
    speichere();
    import_node_fs.default.copyFileSync(import_node_path.default.join(ordner(f.version), "frangor-start.js"), import_node_path.default.join(BASIS, "frangor-start.js"));
    raeumeAuf();
    melde(`Fassung ${f.version} l\xE4uft.`);
    return true;
  } catch (e) {
    melde(`Fassung ${f.version} taugt nicht (${e.message}), zur\xFCck zu ${alt.f.version}.`);
    merk.gesperrt = [.../* @__PURE__ */ new Set([...merk.gesperrt, f.version])];
    speichere();
    await neu.stop();
    if (selbes) {
      aktuell = new Dienst(alt.f, true);
      await aktuell.start();
    } else {
      aktuell = alt;
      if (alt.proc?.connected) alt.proc.send("haupt");
    }
    return false;
  } finally {
    wechselt = false;
  }
}
async function zurueck(grund) {
  const f = merk.vorige ? lies(ordner(merk.vorige)) : null;
  if (!f) return;
  wechselt = true;
  log(`${grund}. Zur\xFCck zu ${f.version}.`);
  merk.gesperrt.push(aktuell.f.version);
  aktuell.ende = true;
  const lief = neben.find((d) => d.f.version === f.version);
  neben = neben.filter((d) => d !== lief);
  merk.neben = merk.neben.filter((n) => n.version !== f.version);
  merk.aktuell = f.version;
  merk.vorige = null;
  speichere();
  if (lief) {
    lief.haupt = true;
    aktuell = lief;
    if (lief.proc?.connected) lief.proc.send("haupt");
  } else {
    aktuell = new Dienst(f, true);
    await aktuell.start();
  }
  wechselt = false;
}
function raeumeAuf() {
  const behalten = /* @__PURE__ */ new Set([merk.aktuell, merk.vorige, ...merk.neben.map((n) => n.version)]);
  for (const v of import_node_fs.default.readdirSync(VERSIONEN)) if (!behalten.has(v) && !v.endsWith(".neu")) import_node_fs.default.rmSync(ordner(v), { recursive: true, force: true });
}
async function schalteAlteAb() {
  for (const n of merk.neben.filter((x) => x.bis < Date.now())) {
    const d = neben.find((x) => x.f.version === n.version);
    neben = neben.filter((x) => x !== d);
    merk.neben = merk.neben.filter((x) => x !== n);
    speichere();
    log(`Alte Fassung ${n.version} wird abgeschaltet.`);
    await d?.stop();
  }
}
var antwort = null;
var melde = (t) => {
  log(t);
  if (antwort) {
    antwort.zeilen.push(t);
    schreibe(ANTWORT, antwort);
  }
};
async function auftrag() {
  if (antwort || wechselt || !import_node_fs.default.existsSync(AUFTRAG)) return;
  const a = liesJson(AUFTRAG);
  import_node_fs.default.rmSync(AUFTRAG, { force: true });
  if (typeof a?.id !== "string") return;
  antwort = { id: a.id, zeilen: [], ende: null };
  let gut = false;
  try {
    melde("Suche auf GitHub nach einer neuen Fassung \u2026");
    const f = await suche();
    if (!f) {
      melde(`Es l\xE4uft schon die neueste Fassung (${merk.aktuell}).`);
      gut = true;
    } else {
      const partien = (await aktuell.lebt())?.partien ?? 0;
      if (partien) melde(f.protokoll === aktuell.f.protokoll ? `Laufende Partien: ${partien}. Sie werden gesichert und gehen gleich weiter.` : `Laufende Partien: ${partien}. Sie laufen auf der alten Fassung zu Ende.`);
      gut = await wechsle(f);
    }
  } catch (e) {
    melde(`Nicht aktualisiert: ${e.message}. Der Server l\xE4uft unver\xE4ndert weiter. Wurde die Fassung gerade erst hochgeladen, in 10 Minuten noch einmal versuchen.`);
  }
  antwort.ende = gut ? "gut" : "schlecht";
  schreibe(ANTWORT, antwort);
  antwort = null;
}
async function befehl() {
  const id = (0, import_node_crypto.randomUUID)(), t = Date.now();
  let gezeigt = 0, neues = t;
  schreibe(AUFTRAG, { id });
  for (; ; ) {
    await new Promise((r) => setTimeout(r, 300));
    const a = liesJson(ANTWORT), meine = a?.id === id ? a : null;
    for (; meine && gezeigt < meine.zeilen.length; gezeigt++) {
      console.log(meine.zeilen[gezeigt]);
      neues = Date.now();
    }
    if (meine?.ende) return meine.ende === "gut" ? 0 : 1;
    if (!meine && Date.now() - t > 2e4) {
      import_node_fs.default.rmSync(AUFTRAG, { force: true });
      console.error("Der Server antwortet nicht. L\xE4uft er? Erst starten, dann noch einmal versuchen.");
      return 1;
    }
    if (Date.now() - neues > 15 * 6e4) {
      console.error("Seit 15 Minuten keine Antwort. Bitte im Protokoll des Servers nachsehen.");
      return 1;
    }
  }
}
async function main() {
  if (args.includes("--aktualisieren")) process.exit(await befehl());
  import_node_fs.default.mkdirSync(VERSIONEN, { recursive: true });
  try {
    merk = JSON.parse(import_node_fs.default.readFileSync(STAND, "utf8"));
  } catch {
    merk = { aktuell: "", vorige: null, gesperrt: [], neben: [] };
  }
  const hier = lies(BASIS);
  if (hier && !lies(ordner(hier.version)) && import_node_fs.default.existsSync(import_node_path.default.join(BASIS, "frangor-karten.json")) && !merk.gesperrt.includes(hier.version)) {
    import_node_fs.default.mkdirSync(ordner(hier.version), { recursive: true });
    for (const d of DATEIEN) import_node_fs.default.copyFileSync(import_node_path.default.join(BASIS, d), import_node_path.default.join(ordner(hier.version), d));
    if (merk.aktuell !== hier.version) {
      merk.vorige = lies(ordner(merk.aktuell || "-")) ? merk.aktuell : null;
      merk.aktuell = hier.version;
    }
    speichere();
  }
  const f = lies(ordner(merk.aktuell || "-"));
  if (!f) {
    console.error("Keine lauff\xE4hige Serverfassung gefunden. Bitte alle Dateien aus Frangor-Server.zip in diesen Ordner legen.");
    process.exit(1);
  }
  log(`Server ${f.version}, Protokoll ${f.protokoll}`);
  aktuell = new Dienst(f, true);
  web.on("error", (e) => {
    console.error(`Port ${PORT} ist nicht frei: ${e.message}`);
    process.exit(1);
  });
  await new Promise((r) => web.listen(PORT, argVal("--lauschen"), () => r()));
  await aktuell.start();
  for (const n of merk.neben) {
    const x = lies(ordner(n.version));
    if (x) {
      const d = new Dienst(x, false);
      neben.push(d);
      void d.start();
    }
  }
  import_node_fs.default.rmSync(AUFTRAG, { force: true });
  setInterval(() => {
    void auftrag();
  }, 1e3);
  void schalteAlteAb();
  setInterval(() => {
    void schalteAlteAb();
  }, 36e5);
  setInterval(async () => {
    for (const d of [aktuell, ...neben]) if (d.bereit) {
      if (await d.lebt()) d.stumm = 0;
      else if (++d.stumm >= 4) {
        log("Server antwortet nicht, Neustart.");
        d.stumm = 0;
        d.proc?.kill("SIGKILL");
      }
    }
  }, 15e3);
}
var geht = false;
var ende = async () => {
  if (geht) return;
  geht = true;
  log("Wird beendet \u2026");
  web.close();
  for (const d of [aktuell, ...neben]) {
    d.ende = true;
    d.proc?.kill("SIGTERM");
  }
  const t = Date.now();
  while ([aktuell, ...neben].some((d) => d.proc) && Date.now() - t < 8e3) await new Promise((r) => setTimeout(r, 100));
  process.exit(0);
};
process.on("SIGINT", () => {
  void ende();
});
process.on("SIGTERM", () => {
  void ende();
});
void main();
