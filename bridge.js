// cmd/mud-wasm/web/bridge.js
//
// 浏览器桥：加载 mud.wasm，把页面传输层 seam（window.MUDTransportFactory）
// 接到本地 wasm 实例。页面本身（cmd/mud-web/static/index.html）只认一个很小的
// 传输接口：
//   send(text)                         发一行命令
//   sendJSON({type:"complete",prefix})  Tab 补全请求
//   scene()                            取场景只读快照（径向菜单用，Promise）
//   close()                            断开
// 进来的消息一律是 {type:"output"|"status"|"completions"|"scene", ...} 的对象，
// 与 WebSocket 分支同形状。
//
// 加载顺序（tools/build_wasm.sh 注入到 </head> 前）：wasm_exec.js → bridge.js →
// 页面自己的脚本。因此页面第一次 connect() 就能看到 MUDTransportFactory，
// 不会先掉进 WebSocket 分支。
//
// 本文件不引任何第三方库；IndexedDB 负责把内存盘快照持久化，刷新页面后接着玩。
//
// 第二十七波加固要点：
//   - 多标签互斥：navigator.locks 独占锁，拿不到锁的标签页进只读模式（能看不能
//     发命令、不写盘）；不支持 Web Locks 时降级为单标签假设，不上第二套心跳机制。
//   - 落盘：脏标记 + 1s 定时刷；换房、买卖/交任务/学艺等关键动作立即落盘；
//     hidden / pagehide 时同步 flush 一次；beforeunload 仅作兜底。
//   - 后台暂停：切后台停 tick，回来按暂停时长提示，绝不补算（世界模拟时间原地不动）。
//   - 加载重试：失败自动重试 3 次，退避 1s/2s/4s；最终失败给「重试」按钮；
//     错误分网络失败 / 解压失败 / 编译失败三类文案。
//   - 旧浏览器无 DecompressionStream 时，先显式提示再下完整包，不静默。
(function () {
  "use strict";

  var DB_NAME = "mud-wasm";
  // 构建号：build_wasm.sh 会把占位符换成这版 wasm 的哈希。
  // 取包用的是 cache:"force-cache"，URL 不带构建号的话，改完引擎玩家还会
  // 一直跑浏览器里那份旧 wasm（线上实测过：前端新、世界旧）。
  var MUD_BUILD = "418256c4d3";
  var STORE = "save";
  var SNAP_KEY = "snapshot";
  var LOCK_NAME = "mud-wasm-world";
  // 心跳节奏（真实毫秒）。Go 侧 mudTick 内部还有 50ms 模拟秒的分片上限。
  var BEAT_MS = 200;
  // 持久化节流：两次定时落盘之间至少隔这么久。
  var PERSIST_INTERVAL_MS = 1000;
  // 加载失败重试退避（毫秒）：1s / 2s / 4s，共 3 次重试。
  var RETRY_DELAYS = [1000, 2000, 4000];
  // 关键动作动词：命中后立即落盘（买卖、交任务、学艺、拜师等）。
  var SAVE_VERBS = {
    buy: 1, sell: 1, quest: 1, learn: 1, apprentice: 1,
    recruit: 1, give: 1, perform: 1, practice: 1, study: 1
  };

  var bridge = {
    onMessage: null,
    worldReady: false,     // mudStart 成功、世界可接收命令
    bootStarted: false,    // wasm 已经开始加载
    timer: null,
    lastPersist: 0,
    pending: [],           // wasm 未就绪时排队的命令：[["feed", text] | ["json", obj]]
    locked: false,         // 拿到 Web Locks 独占锁
    readonly: false,       // 没拿到锁 → 只读：能看局面，不能发命令、不写盘
    dirty: false,          // 有未落盘改动
    paused: false,         // 标签页在后台，tick 已停
    pauseStart: 0,
    retryTimer: null,
    resetting: false       // 正在「重新开始」删档：此后所有落盘路径一律 no-op，防止卸载 flush 把旧档写回
  };

  function emit(msg) {
    if (bridge.onMessage) {
      try { bridge.onMessage(msg); } catch (e) { console.error("[wasm] 页面处理消息出错：", e); }
    }
  }

  // 加载进度借 #conn 横幅显示；世界起来后必须撤掉，否则会一直挂在页面顶部。
  var PROGRESS_RE = /^(正在下载游戏|正在解压游戏|你的浏览器不支持压缩传输)/;
  function clearProgress() {
    var conn = document.getElementById("conn");
    if (conn && PROGRESS_RE.test(conn.textContent || "")) conn.classList.remove("show");
  }

  function setConn(text) {
    var conn = document.getElementById("conn");
    if (!conn) return;
    conn.textContent = text;
    conn.classList.add("show");
  }

  // 只读 / 暂停共用一条常驻横幅：只读优先，两者互不打架。
  function renderBanner() {
    var el = document.getElementById("banner");
    if (!el) return;
    var text = bridge.readonly ? "已在另一个标签页运行，当前为只读模式"
      : bridge.paused ? "已暂停（标签页在后台）" : "";
    el.textContent = text;
    el.classList.toggle("show", !!text);
  }

  // ---------- IndexedDB ----------

  function idbOpen() {
    return new Promise(function (resolve, reject) {
      var req = indexedDB.open(DB_NAME, 1);
      req.onupgradeneeded = function () {
        req.result.createObjectStore(STORE);
      };
      req.onsuccess = function () { resolve(req.result); };
      req.onerror = function () { reject(req.error); };
    });
  }

  function idbGet(db, key) {
    return new Promise(function (resolve, reject) {
      var tx = db.transaction(STORE, "readonly");
      var rq = tx.objectStore(STORE).get(key);
      rq.onsuccess = function () { resolve(rq.result == null ? null : rq.result); };
      rq.onerror = function () { reject(rq.error); };
    });
  }

  function idbPut(db, key, value) {
    return new Promise(function (resolve, reject) {
      var tx = db.transaction(STORE, "readwrite");
      tx.objectStore(STORE).put(value, key);
      tx.oncomplete = function () { resolve(); };
      tx.onerror = function () { reject(tx.error); };
    });
  }

  function readSnapshot() {
    return idbOpen().then(function (db) { return idbGet(db, SNAP_KEY); })
      .catch(function (e) { console.error("[wasm] IndexedDB 读取失败：", e); return null; });
  }

  // 写快照后回读比对；不一致不许静默丢档——控制台报错并在页面提示。
  function persistSnapshot(snap) {
    return idbOpen().then(function (db) {
      return idbPut(db, SNAP_KEY, snap).then(function () { return idbGet(db, SNAP_KEY); });
    }).then(function (back) {
      if (JSON.stringify(back) !== JSON.stringify(snap)) {
        console.error("[wasm] 存档回读校验不一致，可能丢档：", back, snap);
        setConn("存档回读校验失败，请留意进度");
      }
    }).catch(function (e) { console.error("[wasm] 存档持久化失败：", e); });
  }

  // 「重新开始」：删掉本地快照记录。删除失败由调用方接住并提示，不假装成功。
  function resetSnapshot() {
    // 任何 await 之前同步置位：此后卸载 flush / tick / 关键动作等所有落盘路径
    // 一律 no-op，防止 pagehide/beforeunload 又把内存里的旧档写回刚删掉的空档。
    bridge.resetting = true;
    return idbOpen().then(function (db) {
      return new Promise(function (resolve, reject) {
        var tx = db.transaction(STORE, "readwrite");
        tx.objectStore(STORE).delete(SNAP_KEY);
        tx.oncomplete = resolve;
        tx.onerror = function () { reject(tx.error); };
      });
    });
  }

  // ---------- 世界调用 ----------

  function currentRoomPath() {
    try {
      var s = JSON.parse(window.mudStatus());
      return (s && s.room_path) || "";
    } catch (e) { return ""; }
  }

  // 总线取件：每次命令 / 每拍心跳之后拉一次 cursor 之后的新消息。
  // cursor=0 的第一拉只给各话题当前状态，不会把文字历史重贴一遍。
  if (typeof bridge.busCursor !== "number") bridge.busCursor = 0;
  function pumpBus() {
    if (!bridge.worldReady || typeof window.mudBus !== "function") return;
    try {
      var res = JSON.parse(window.mudBus(bridge.busCursor, ""));
      if (res && typeof res.cursor === "number") bridge.busCursor = res.cursor;
      if (res && res.messages && res.messages.length) {
        emit({ type: "bus", messages: res.messages, cursor: res.cursor });
      }
    } catch (e) { console.error("[bus] 取件失败：", e); }
  }

  function feed(text) {
    var beforeRoom = currentRoomPath();
    var out;
    try { out = window.mudFeed(text); }
    catch (e) { console.error("[wasm] mudFeed 失败：", e); return; }
    if (out) emit({ type: "output", text: out });
    pushStatus();
    pumpBus();
    if (bridge.readonly) return;
    bridge.dirty = true;
    var verb = (String(text).trim().split(/\s+/)[0] || "").toLowerCase();
    var afterRoom = currentRoomPath();
    // 换房、或命中买卖/交任务/学艺等关键动作：立即落盘，不等下一拍。
    if ((afterRoom && afterRoom !== beforeRoom) || SAVE_VERBS[verb]) doPersist();
  }

  function complete(obj) {
    var cands;
    try { cands = JSON.parse(window.mudCompletions((obj && obj.prefix) || "")); }
    catch (e) { cands = []; }
    emit({ type: "completions", data: cands });
  }

  // 场景只读快照：与原生 WS 的 {"type":"scene"} 帧同构。轮盘通过 transport.scene()
  // 取，页面不直摸 window.mudScene，保证 wasm / WS 两条链路一致。
  function readScene() {
    if (!bridge.worldReady || typeof window.mudScene !== "function") return null;
    try {
      var sc = JSON.parse(window.mudScene());
      return sc || null;
    } catch (e) { return null; }
  }

  function pushStatus() {
    try {
      emit({ type: "status", data: JSON.parse(window.mudStatus()) });
    } catch (e) { /* 状态取不到就占位，不刷屏 */ }
  }

  function doPersist() {
    // 只读标签页绝不写盘；删档流程中（resetting）与世界没起来也不写。
    if (bridge.readonly || bridge.resetting || !bridge.worldReady) return;
    // 先把角色与单例写进内存盘（等价原生 SaveAll），再整盘导出。
    // 少了 mudSave，快照里只有房间 reset，玩家档会丢，刷新后进度归零。
    try { window.mudSave(); }
    catch (e) { console.error("[wasm] 落档失败：", e); }
    var snap;
    try { snap = JSON.parse(window.mudExportSave()); }
    catch (e) { console.error("[wasm] 导出存档失败：", e); return; }
    bridge.lastPersist = Date.now();
    bridge.dirty = false;
    persistSnapshot(snap);
  }

  function persistThrottled() {
    if (bridge.readonly || bridge.resetting || !bridge.dirty) return;
    var now = Date.now();
    if (now - bridge.lastPersist < PERSIST_INTERVAL_MS) return;
    bridge.lastPersist = now;
    bridge.dirty = false;
    doPersist();
  }

  function tick() {
    if (!bridge.worldReady || bridge.paused) return;
    var out;
    try { out = window.mudTick(BEAT_MS); }
    catch (e) { console.error("[wasm] mudTick 失败：", e); return; }
    if (out) emit({ type: "output", text: out });
    pushStatus();
    pumpBus();
    persistThrottled();
  }

  // ---------- 后台暂停（不补算） ----------

  function onVisibility() {
    var hidden = document.visibilityState === "hidden";
    if (hidden) {
      if (bridge.timer) { clearInterval(bridge.timer); bridge.timer = null; }
      if (!bridge.paused) {
        bridge.paused = true;
        bridge.pauseStart = Date.now();
      }
      renderBanner();
      // 切后台前 flush 一次（同步调用，不 await；只读模式内部会跳过写盘）。
      doPersist();
      return;
    }
    if (bridge.paused) {
      var away = Math.max(0, Date.now() - bridge.pauseStart);
      bridge.paused = false;
      renderBanner();
      if (!bridge.readonly && bridge.worldReady) {
        bridge.timer = setInterval(tick, BEAT_MS);
        var m = Math.floor(away / 60000);
        var s = Math.floor((away % 60000) / 1000);
        emit({ type: "output", text: "（已暂停 " + m + " 分 " + s + " 秒）" });
      }
    }
  }

  // ---------- 多标签互斥（navigator.locks） ----------

  function acquireLock(cb) {
    if (typeof navigator === "undefined" || !navigator.locks ||
        typeof navigator.locks.request !== "function") {
      console.warn("[wasm] 浏览器不支持 Web Locks，按单标签运行（无多标签互斥）");
      cb(true);
      return;
    }
    var releaseHold;
    try {
      var p = navigator.locks.request(LOCK_NAME, { mode: "exclusive", ifAvailable: true },
        function () {
          bridge.locked = true;
          cb(true);
          // 返回一个永不 resolve 的 promise：锁持有到页面卸载，不被提前释放。
          return new Promise(function (resolve) { releaseHold = resolve; });
        });
      if (p && typeof p.catch === "function") {
        p.catch(function () { cb(false); }); // ifAvailable 拿不到锁会 reject
      }
    } catch (e) {
      cb(false);
    }
  }

  // ---------- wasm 加载 ----------

  // 带进度的取件：8.9MB 的 wasm 在劣速网络下要几十秒，不给进度用户会以为卡死。
  function fetchWithProgress(url, label) {
    return fetch(url, { cache: "force-cache" }).then(function (r) {
      if (!r.ok) { var ne = new Error(url + " HTTP " + r.status); ne.__net = true; throw ne; }
      var total = Number(r.headers.get("content-length") || 0);
      if (!r.body || !r.body.getReader) return r.arrayBuffer();
      var reader = r.body.getReader();
      var chunks = [];
      var got = 0;
      return (function pump() {
        return reader.read().then(function (s) {
          if (s.done) {
            var out = new Uint8Array(got);
            var off = 0;
            for (var i = 0; i < chunks.length; i++) { out.set(chunks[i], off); off += chunks[i].length; }
            return out.buffer;
          }
          chunks.push(s.value);
          got += s.value.length;
          if (total) {
            var pct = Math.floor(got * 100 / total);
            setConn(label + " " + pct + "%（" + (got / 1048576).toFixed(1) + "/" + (total / 1048576).toFixed(1) + " MB）");
          } else {
            setConn(label + " " + (got / 1048576).toFixed(1) + " MB");
          }
          return pump();
        });
      })();
    }).catch(function (e) {
      if (!e.__net) e.__net = true; // fetch 抛错归为网络失败
      throw e;
    });
  }

  // 传输优先走 gzip 预压版（8.9MB → 2.3MB）：劣速网络下这才是能用的差别。
  // 服务器若替我们解过压（带 Content-Encoding），拿到的就不是 gzip 魔数，直接当 wasm 用。
  // 单文件发布（豆包 doubao-html）时，wasm 以 base64 内嵌在页面里，
  // 运行时不再有 mud.wasm.gz 可 fetch。有内嵌包就直接用，没有就走原链路。
  function embeddedWasm() {
    var b64 = window.__MUD_WASM_B64;
    if (!b64) return null;
    var bin = atob(b64), n = bin.length, u8 = new Uint8Array(n);
    for (var i = 0; i < n; i++) u8[i] = bin.charCodeAt(i);
    return u8.buffer;
  }

  function fetchWasmBuffer() {
    var emb = embeddedWasm();
    if (emb) {
      var eh = new Uint8Array(emb, 0, 2);
      if (!(eh[0] === 0x1f && eh[1] === 0x8b)) return Promise.resolve(emb);
      if (typeof DecompressionStream !== "function") {
        return Promise.reject(new Error("浏览器不支持解压，无法加载内嵌包"));
      }
      setConn("正在解压游戏……");
      var es = new Blob([emb]).stream().pipeThrough(new DecompressionStream("gzip"));
      return new Response(es).arrayBuffer();
    }
    function plain() { return fetchWithProgress("mud.wasm?v=" + MUD_BUILD, "正在下载游戏"); }
    if (typeof DecompressionStream !== "function") {
      // 旧浏览器不支持压缩传输：必须显式提示用户在下完整包，不许静默。
      setConn("你的浏览器不支持压缩传输，正在下载完整包（约 8.9MB）……");
      return plain();
    }
    return fetchWithProgress("mud.wasm.gz?v=" + MUD_BUILD, "正在下载游戏")
      .then(function (buf) {
        var head = new Uint8Array(buf, 0, 2);
        if (!(head[0] === 0x1f && head[1] === 0x8b)) return buf; // 已解压，原样返回
        setConn("正在解压游戏……");
        var stream = new Blob([buf]).stream().pipeThrough(new DecompressionStream("gzip"));
        return new Response(stream).arrayBuffer();
      })
      .catch(function (e) {
        console.warn("[wasm] gzip 通道失败，改用原文件：", e);
        e.__decompress = true;
        return plain();
      });
  }

  function loadInstanceOnce(go) {
    return fetchWasmBuffer()
      .then(function (b) { return WebAssembly.instantiate(b, go.importObject); })
      .then(function (r) { return r.instance; });
  }

  // 错误分类：网络失败 / 解压失败 / 编译失败，三类文案分开写，不都甩「请刷新页面」。
  function classifyLoadError(e) {
    if (e && e.__decompress) return "解压失败：" + (e.message || e);
    if (e && (e.name === "CompileError" || e instanceof WebAssembly.CompileError)) {
      return "编译失败：" + e.name + " " + (e.message || "");
    }
    if (e && e.__net) return "网络失败：" + (e.message || e);
    return "编译失败：" + ((e && e.name) || "Error") + " " + ((e && e.message) || "");
  }

  // 重试按钮事件绑定（幂等）。bridge.js 在 <head> 末尾执行，#retry-btn 还在后面的
  // #toolbar 里，顶层立即 getElementById 会拿到 null；所以延迟到 DOM 就绪再绑，
  // showRetryButton 露出按钮时也补绑一次兜底。
  var retryBound = false;
  function bindRetryButton() {
    if (retryBound) return;
    var b = document.getElementById("retry-btn");
    if (!b) return;
    retryBound = true;
    b.addEventListener("click", function () {
      bridge.bootStarted = false;
      if (bridge.retryTimer) { clearTimeout(bridge.retryTimer); bridge.retryTimer = null; }
      startWasm();
    });
  }

  function showRetryButton() {
    bindRetryButton(); // 兜底：DOM 晚到时，露出按钮的同时补绑
    var b = document.getElementById("retry-btn");
    if (b) b.hidden = false;
  }
  function hideRetryButton() {
    var b = document.getElementById("retry-btn");
    if (b) b.hidden = true;
  }

  // 外层包自动重试：退避 1s/2s/4s；三次都失败后露出「重试」按钮，手动再走全流程。
  function loadWithRetry(go) {
    return new Promise(function (resolve, reject) {
      var attempt = 0;
      function attemptLoad() {
        loadInstanceOnce(go).then(resolve, function (err) {
          if (attempt < RETRY_DELAYS.length) {
            var delay = RETRY_DELAYS[attempt];
            attempt++;
            setConn(classifyLoadError(err) + "，" + (delay / 1000) + " 秒后自动重试（第 " + attempt + " 次）……");
            bridge.retryTimer = setTimeout(attemptLoad, delay);
          } else {
            setConn(classifyLoadError(err) + "，请点「重试」按钮或刷新页面");
            showRetryButton();
            reject(err);
          }
        });
      }
      attemptLoad();
    });
  }

  // go.run 里的 main 是世界循环，不返回；导出函数在 main 开头同步挂上，
  // 所以不能等 go.run 的 promise，改为轮询导出函数是否就位（最多 15 秒）。
  function waitExports(cb) {
    var n = 0;
    (function poll() {
      if (typeof window.mudStart === "function") { cb(); return; }
      if (++n > 300) {
        console.error("[wasm] 等 mudStart 超时（15s）");
        setConn("世界启动超时，请刷新页面");
        return;
      }
      setTimeout(poll, 50);
    })();
  }

  function bootWorld() {
    if (bridge.worldReady) return;
    readSnapshot().then(function (snap) {
      if (snap && Object.keys(snap).length) {
        try { window.mudImportSave(JSON.stringify(snap)); }
        catch (e) { console.error("[wasm] 导入存档失败：", e); }
      }
      var startRes;
      try { startRes = JSON.parse(window.mudStart("{}")); }
      catch (e) {
        console.error("[wasm] mudStart 失败：", e);
        setConn("世界初始化失败，请刷新页面");
        return;
      }
      if (startRes.output) emit({ type: "output", text: startRes.output });
      if (startRes.status) emit({ type: "status", data: startRes.status });
      bridge.worldReady = true;
      clearProgress();
      pumpBus();
      window.mudReadonly = bridge.readonly;
      renderBanner();

      if (!bridge.readonly) {
        bridge.timer = setInterval(tick, BEAT_MS);
        window.addEventListener("beforeunload", doPersist); // 兜底，不能依赖它
        document.addEventListener("visibilitychange", onVisibility);
        window.addEventListener("pagehide", function () { doPersist(); });
      }
      // 回放加载期间排队的命令（只读模式 send 已直接丢弃，这里不会有命令）。
      var q = bridge.pending;
      bridge.pending = [];
      for (var i = 0; i < q.length; i++) {
        if (q[i][0] === "feed") feed(q[i][1]); else complete(q[i][1]);
      }
    });
  }

  function startWasm() {
    if (bridge.bootStarted) return;
    bridge.bootStarted = true;
    hideRetryButton();
    if (typeof Go !== "function") {
      console.error("[wasm] wasm_exec.js 未加载，无法启动世界");
      setConn("wasm 运行时缺失，请检查 wasm_exec.js");
      return;
    }
    var go = new Go();
    loadWithRetry(go).then(function (inst) {
      go.run(inst);                 // 不 await：main 不返回
      waitExports(bootWorld);
    }).catch(function (e) {
      console.error("[wasm] 加载 mud.wasm 失败：", e);
    });
  }

  // 手动「重试」：重置计数，重新走整个加载流程。
  // DOM 尚未就绪时挂 DOMContentLoaded 再绑；已就绪则立即绑。
  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", bindRetryButton);
  } else {
    bindRetryButton();
  }

  // ---------- 传输层实现 ----------

  // 页面在 DOMContentLoaded 前就会 connect()；这里同步定义 factory，
  // 返回的代理先排队、世界起来后回放。
  function MUDTransportFactory(opts) {
    bridge.onMessage = (opts && opts.onMessage) || bridge.onMessage;

    acquireLock(function (granted) {
      bridge.readonly = !granted;
      renderBanner();
      if (bridge.readonly) {
        emit({ type: "output", text: "（当前为只读模式，不能操作角色）" });
      }
      startWasm();
    });

    return {
      send: function (text) {
        if (bridge.readonly) {
          emit({ type: "output", text: "（只读模式：命令已忽略——本标签页不能操作角色）" });
          return;
        }
        if (bridge.worldReady) feed(text);
        else bridge.pending.push(["feed", text]);
      },
      sendJSON: function (obj) {
        if (bridge.readonly) return;
        if (bridge.worldReady) complete(obj);
        else bridge.pending.push(["json", obj]);
      },
      scene: function () {
        // 轮盘取场景走传输层：wasm 这里同步读 mudScene()；世界没起来就给 null，
        // 轮盘静默不显示，不排队、不阻塞呼出手势。
        return new Promise(function (resolve) { resolve(readScene()); });
      },
      close: function () {
        if (bridge.timer) { clearInterval(bridge.timer); bridge.timer = null; }
      }
    };
  }

  window.MUDTransportFactory = MUDTransportFactory;
  window.mudResetSave = resetSnapshot;
  // 仅给无头自检（tools/bridge_check.mjs）挂钩，浏览器页面不使用。
  window.__mudBridge = { bindRetryButton: bindRetryButton, showRetryButton: showRetryButton };
})();
