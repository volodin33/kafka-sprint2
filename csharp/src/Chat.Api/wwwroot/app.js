"use strict";

// Два независимых пользователя; собеседник каждого — другой.
const USERS = [
  { id: "Alice", peer: "Hatter" },
  { id: "Hatter", peer: "Alice" },
];

const logEl = document.querySelector(".log");
const panels = new Map();

// ---------- журнал ----------

function log(kind, text) {
  const line = document.createElement("div");
  line.className = `log-${kind}`;
  const time = new Date().toLocaleTimeString("ru-RU");
  line.innerHTML = `<span class="t">${time}</span>${escapeHtml(text)}`;
  logEl.appendChild(line);
  logEl.scrollTop = logEl.scrollHeight;
}

function escapeHtml(text) {
  return String(text)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;");
}

// ---------- HTTP ----------

async function api(userId, method, path, body) {
  const headers = {};
  if (userId) headers["X-User-Id"] = userId;
  if (body !== undefined) headers["Content-Type"] = "application/json";

  const response = await fetch(path, {
    method,
    headers,
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });
  if (!response.ok) {
    let detail = `HTTP ${response.status}`;
    try {
      const problem = await response.json();
      detail += `: ${problem.title ?? ""} ${problem.detail ?? ""}`.trim();
    } catch {
      // Тело не JSON — оставляем только статус.
    }
    throw new Error(detail);
  }
  if (response.status === 202 || response.status === 204) return null;
  return response.json().catch(() => null);
}

// ---------- панели ----------

function wirePanel(section) {
  const id = section.dataset.user;
  const user = USERS.find((candidate) => candidate.id === id);
  const state = { ws: null, history: [] };
  panels.set(id, state);

  const statusEl = section.querySelector(".status");
  const connectBtn = section.querySelector(".connect-btn");
  const historyEl = section.querySelector(".history");
  const blockBtn = section.querySelector(".block-btn");
  const blocksState = section.querySelector(".blocks-state");
  const form = section.querySelector(".send-form");
  const input = section.querySelector(".message-input");

  function setStatus(connected, text) {
    statusEl.textContent = text;
    statusEl.className = `status ${connected === null
      ? "status-connecting"
      : connected ? "status-on" : "status-off"}`;
    connectBtn.textContent = connected ? "Отключить" : "Подключить";
  }

  function renderHistory() {
    historyEl.innerHTML = "";
    if (state.history.length === 0) {
      const empty = document.createElement("div");
      empty.className = "history-empty";
      empty.textContent = "Сообщений пока нет.";
      historyEl.appendChild(empty);
      return;
    }
    for (const entry of state.history) {
      const row = document.createElement("div");
      row.className = `msg msg-${entry.dir}`;
      // Входящие — жирным, с ником собеседника; исходящие — обычные, без подписи.
      row.innerHTML = entry.dir === "in"
        ? `<span class="meta">${escapeHtml(entry.from)}:</span> ${escapeHtml(entry.text)}`
        : escapeHtml(entry.text);
      historyEl.appendChild(row);
    }
    historyEl.scrollTop = historyEl.scrollHeight;
  }

  function addHistory(entry) {
    state.history.push(entry);
    renderHistory();
  }

  state.renderHistory = renderHistory;

  async function refreshBlocks() {
    try {
      const data = await api(id, "GET", "/me/blocks");
      const blocked = data?.blocked_sender_ids ?? [];
      const peerBlocked = blocked.includes(user.peer);
      blockBtn.dataset.blocked = peerBlocked ? "1" : "0";
      blockBtn.textContent = peerBlocked ? `Разблокировать ${user.peer}` : `Заблокировать ${user.peer}`;
      blocksState.textContent = blocked.length > 0 ? `Заблокировано: ${blocked.join(", ")}` : "Блокировок нет";
    } catch (error) {
      blocksState.textContent = "Не удалось получить список блокировок.";
      log("error", `${id}: GET /me/blocks — ${error.message}`);
    }
  }

  blockBtn.addEventListener("click", async () => {
    try {
      const method = blockBtn.dataset.blocked === "1" ? "DELETE" : "PUT";
      await api(id, method, `/me/blocks/${user.peer}`);
      log("http", `${id}: ${method} /me/blocks/${user.peer} — 202`);
      await refreshBlocks();
    } catch (error) {
      log("error", `${id}: блокировка — ${error.message}`);
    }
  });

  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    const text = input.value.trim();
    if (!text) return;
    try {
      await api(id, "POST", "/messages", { recipient_id: user.peer, message: text });
      addHistory({ dir: "out", text });
      log("http", `${id}: POST /messages — 202`);
    } catch (error) {
      log("error", `${id}: отправка — ${error.message}`);
    }
    input.value = "";
    input.focus();
  });

  function connect() {
    if (state.ws) return;
    const scheme = location.protocol === "https:" ? "wss" : "ws";
    const url = `${scheme}://${location.host}/ws?user_id=${encodeURIComponent(id)}`;
    const ws = new WebSocket(url);
    state.ws = ws;
    setStatus(null, "подключение…");
    log("ws", `${id}: подключение ${url}`);

    ws.addEventListener("open", () => {
      setStatus(true, "подключено");
      log("ws", `${id}: соединение установлено`);
      refreshBlocks();
    });
    ws.addEventListener("message", (event) => {
      let text = event.data;
      let from = "";
      try {
        const message = JSON.parse(event.data);
        text = message.message;
        from = message.user_id;
      } catch {
        // Не JSON — показываем сырое событие.
      }
      addHistory({ dir: "in", from, text });
      log("ws", `${id}: входящее — ${text}`);
    });
    ws.addEventListener("close", () => {
      if (state.ws === ws) state.ws = null;
      setStatus(false, "отключено");
      log("ws", `${id}: соединение закрыто`);
    });
    ws.addEventListener("error", () => log("error", `${id}: ошибка WebSocket`));
  }

  function disconnect() {
    state.ws?.close();
  }

  connectBtn.addEventListener("click", () => (state.ws ? disconnect() : connect()));

  renderHistory();
  refreshBlocks();
}

// ---------- словарь цензуры ----------

const dictCurrent = document.querySelector(".dict-current");
const dictVersion = document.querySelector(".dict-version");
const dictWords = document.querySelector(".dict-words");
const dictSave = document.querySelector(".dict-save");

function renderDictionary(snapshot) {
  dictCurrent.innerHTML = `Текущий словарь: <strong>v${snapshot.version}</strong> ` +
    (snapshot.words.length > 0
      ? snapshot.words.map((word) => `<span class="chip">${escapeHtml(word)}</span>`).join(" ")
      : "<em>пуст</em>");
  dictVersion.value = snapshot.version;
  dictWords.value = snapshot.words.join(", ");
}

async function loadDictionary() {
  try {
    const snapshot = await api(null, "GET", "/admin/censorship-rules");
    renderDictionary(snapshot);
    log("http", `GET /admin/censorship-rules — версия ${snapshot.version}`);
  } catch (error) {
    dictCurrent.textContent = "Снимок словаря ещё не публиковался.";
    log("http", `GET /admin/censorship-rules — ${error.message}`);
  }
}

dictSave.addEventListener("click", async () => {
  const version = Number.parseInt(dictVersion.value, 10);
  const words = dictWords.value.split(",").map((word) => word.trim()).filter(Boolean);
  if (!Number.isInteger(version) || version < 1) {
    log("error", "Словарь: версия должна быть целым числом не меньше 1.");
    return;
  }
  try {
    await api(null, "PUT", "/admin/censorship-rules", { version, words });
    log("http", `PUT /admin/censorship-rules — 202 (версия ${version})`);
    await loadDictionary();
  } catch (error) {
    log("error", `Словарь: сохранение — ${error.message}`);
  }
});

// ---------- общие кнопки ----------

document.querySelector(".clear-log").addEventListener("click", () => {
  logEl.innerHTML = "";
  log("info", "Журнал очищен.");
});

document.querySelector(".clear-histories").addEventListener("click", () => {
  for (const state of panels.values()) {
    state.history = [];
    state.renderHistory();
  }
  log("info", "Истории сообщений очищены.");
});

// ---------- запуск ----------

document.querySelectorAll(".panel").forEach(wirePanel);
loadDictionary();
log("info", "Страница загружена. Подключите панели WebSocket для приёма сообщений.");
