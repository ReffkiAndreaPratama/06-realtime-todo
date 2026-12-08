"use strict";
/* Realtime Todo frontend: REST for writes, WebSocket for live updates.
   The server is the source of truth — every inbound event re-renders from
   the local mirror, and the initial snapshot seeds it. */

let todos = [];
let filter = "all";
let socket = null;

const listEl = document.getElementById("todo-list");
const emptyEl = document.getElementById("empty");
const countsEl = document.getElementById("counts");
const statusText = document.getElementById("status-text");
const dotEl = document.getElementById("dot");
const clientsEl = document.getElementById("clients");

function visibleTodos() {
  return todos.filter((t) =>
    filter === "all" ? true : filter === "active" ? !t.done : t.done);
}

function render() {
  listEl.innerHTML = "";
  for (const todo of visibleTodos()) {
    const li = document.createElement("li");
    if (todo.done) li.className = "done";

    const box = document.createElement("input");
    box.type = "checkbox";
    box.checked = todo.done;
    box.addEventListener("change", () => setDone(todo.id, box.checked));

    const title = document.createElement("span");
    title.className = "title";
    title.textContent = todo.title;

    const del = document.createElement("button");
    del.className = "del";
    del.textContent = "✕";
    del.title = "Delete";
    del.addEventListener("click", () => removeTodo(todo.id));

    li.append(box, title, del);
    listEl.appendChild(li);
  }
  emptyEl.style.display = visibleTodos().length === 0 ? "block" : "none";
  const open = todos.filter((t) => !t.done).length;
  countsEl.textContent = `${todos.length} total · ${open} open · ${todos.length - open} done`;
}

async function api(method, path, body) {
  const res = await fetch(path, {
    method,
    headers: { "Content-Type": "application/json" },
    body: body ? JSON.stringify(body) : undefined,
  });
  if (!res.ok) throw new Error(`${method} ${path} -> ${res.status}`);
  return res.status === 204 ? null : res.json();
}

async function setDone(id, done) {
  try { await api("PATCH", `/api/todos/${id}`, { done }); }
  catch (e) { console.error(e); render(); }
}

async function removeTodo(id) {
  try { await api("DELETE", `/api/todos/${id}`); }
  catch (e) { console.error(e); }
}

document.getElementById("add-form").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const input = document.getElementById("new-title");
  const title = input.value.trim();
  if (!title) return;
  try {
    await api("POST", "/api/todos", { title });
    input.value = "";
  } catch (e) { console.error(e); }
});

document.querySelectorAll("[data-filter]").forEach((btn) => {
  btn.addEventListener("click", () => {
    filter = btn.dataset.filter;
    document.querySelectorAll("[data-filter]").forEach((b) => b.classList.toggle("active", b === btn));
    render();
  });
});

document.getElementById("clear-done").addEventListener("click", async () => {
  try { await api("POST", "/api/todos/clear-done", {}); } catch (e) { console.error(e); }
});

function connect() {
  const proto = location.protocol === "https:" ? "wss" : "ws";
  socket = new WebSocket(`${proto}://${location.host}/ws`);
  socket.addEventListener("open", () => {
    dotEl.classList.add("on");
    statusText.textContent = "live";
  });
  socket.addEventListener("close", () => {
    dotEl.classList.remove("on");
    statusText.textContent = "reconnecting…";
    setTimeout(connect, 1500);
  });
  socket.addEventListener("message", (ev) => {
    let msg;
    try { msg = JSON.parse(ev.data); } catch { return; }
    if (msg.type === "snapshot" || msg.type === "reset") {
      todos = msg.todos || [];
      if (msg.clients) clientsEl.textContent = msg.clients;
      render();
    } else if (msg.type === "created") {
      if (!todos.some((t) => t.id === msg.todo.id)) todos.push(msg.todo);
      render();
    } else if (msg.type === "updated") {
      const i = todos.findIndex((t) => t.id === msg.todo.id);
      if (i >= 0) todos[i] = msg.todo;
      render();
    } else if (msg.type === "deleted") {
      todos = todos.filter((t) => t.id !== msg.id);
      render();
    } else if (msg.type === "presence") {
      clientsEl.textContent = msg.clients;
    }
  });
}

connect();
