"use strict";

const RECENT_MAIL_LIMIT = 128;
const DISPLAYED_MAIL = 6;
const LIVE_MAIL_WINDOW_MILLIS = 1000;
const byId = id => document.getElementById(id);
const stage = byId("ring-stage");
const ringNodes = byId("ring-nodes");
const canvas = byId("mail-canvas");
const context = canvas.getContext("2d");
const timeFormat = new Intl.DateTimeFormat(undefined, {
    hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23"
});
const style = getComputedStyle(document.documentElement);
const mailColors = {
    heartbeat: style.getPropertyValue("--mint").trim(),
    append: style.getPropertyValue("--lilac").trim(),
    vote: style.getPropertyValue("--gold").trim(),
    dropped: style.getPropertyValue("--red").trim()
};

let cluster = null;
let connected = false;
let action = null;
let selectedId = null;
let epoch = null;
let cursor = 0;
let skippedMail = 0;
let recentMail = [];
let paused = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
let flights = [];
let positions = new Map();
let nodeButtons = new Map();
let frame = null;
let geometry = {width: 0, height: 0, x: 0, y: 0, radius: 0};

function text(id, value) {
    const element = byId(id);
    const next = String(value);
    if (element.textContent !== next) element.textContent = next;
}

function setConnection(label, state) {
    byId("connection").dataset.state = state;
    text("connection", label);
}

function quorumMet(group) {
    return group !== null && group.online >= group.required;
}

function renderSummary() {
    const {started, leaderId, quorum, newQuorum, nodes} = cluster;
    const hasQuorum = quorumMet(quorum) && (!newQuorum || quorumMet(newQuorum));
    const health = !started ? "Not started" : leaderId ? "Ready" : hasQuorum ? "Electing" : "No quorum";
    const level = leaderId ? "ok" : started && !hasQuorum ? "error" : "pending";
    text("health", health);
    byId("health").dataset.state = level;
    text("leader", leaderId ? `Node ${leaderId}` : "—");
    text("term", nodes.length ? Math.max(...nodes.map(node => node.term)) : "—");
    text("commit", nodes.length ? latestCommit() : "—");

    byId("ring-center").dataset.state = level;
    text("quorum-label", newQuorum ? "Joint quorum" : "Local quorum");
    if (newQuorum) {
        text("quorum-value", hasQuorum ? "Met" : "Missing");
        text("quorum-detail", `Old ${quorum.online}/${quorum.required} · New ${newQuorum.online}/${newQuorum.required} required`);
    } else {
        text("quorum-value", started ? `${quorum.online} / ${quorum.total}` : "—");
        text("quorum-detail", started ? `${quorum.required} voters required` : "Start the cluster to see voters");
    }
}

function latestCommit() {
    return Math.max(0, ...cluster.nodes.map(node => node.commitIndex));
}

function roleOf(node) {
    if (node.joining && node.online) return "joining";
    if (!node.online && node.status !== "STARTING" && node.status !== "FAILED") return "stopped";
    return node.status.toLowerCase();
}

function titleCase(word) {
    return word.charAt(0).toUpperCase() + word.slice(1);
}

function renderNodes() {
    const ids = new Set(cluster.nodes.map(node => node.id));
    if (selectedId && !ids.has(selectedId)) selectedId = null;
    for (const [id, button] of nodeButtons) {
        if (ids.has(id)) continue;
        button.remove();
        nodeButtons.delete(id);
    }
    for (const node of cluster.nodes) {
        let button = nodeButtons.get(node.id);
        if (!button) {
            button = document.createElement("button");
            button.className = "ring-node";
            button.type = "button";
            const label = document.createElement("span");
            label.textContent = node.id;
            const caption = document.createElement("span");
            caption.className = "node-caption";
            caption.setAttribute("aria-hidden", "true");
            button.append(label, caption);
            button.addEventListener("click", () => focusNode(node.id));
            nodeButtons.set(node.id, button);
            ringNodes.append(button);
        }
        const role = roleOf(node);
        button.dataset.role = role;
        button.lastElementChild.textContent = titleCase(role);
        button.setAttribute("aria-label", `Node ${node.id}, ${role}, term ${node.term}, commit ${node.commitIndex}`);
        button.setAttribute("aria-pressed", String(selectedId === node.id));
    }
    layoutNodes();
}

function layoutNodes() {
    const {width, height} = stage.getBoundingClientRect();
    const radius = Math.max(0, Math.min(width, height) / 2 - 46);
    geometry = {width, height, x: width / 2, y: height / 2, radius};
    const scale = Math.min(2, window.devicePixelRatio || 1);
    const pixelsWide = Math.round(width * scale);
    const pixelsHigh = Math.round(height * scale);
    if (canvas.width !== pixelsWide || canvas.height !== pixelsHigh) {
        canvas.width = pixelsWide;
        canvas.height = pixelsHigh;
    }
    if (context) context.setTransform(scale, 0, 0, scale, 0, 0);
    positions = new Map();
    const nodes = cluster?.nodes ?? [];
    const spacing = nodes.length > 1 ? 2 * radius * Math.sin(Math.PI / nodes.length) : 64;
    const size = Math.min(56, Math.max(17, Math.floor(spacing * 0.68)));
    ringNodes.classList.toggle("dense", size < 40);
    nodes.forEach((node, index) => {
        const angle = -Math.PI / 2 + index * 2 * Math.PI / nodes.length;
        const x = geometry.x + radius * Math.cos(angle);
        const y = geometry.y + radius * Math.sin(angle);
        positions.set(node.id, {x, y, angle});
        const button = nodeButtons.get(node.id);
        button.style.left = `${x}px`;
        button.style.top = `${y}px`;
        button.style.setProperty("--node-size", `${size}px`);
    });
    requestPaint();
}

function focusNode(id) {
    selectedId = selectedId === id ? null : id;
    for (const [nodeId, button] of nodeButtons) {
        button.setAttribute("aria-pressed", String(nodeId === selectedId));
    }
    renderInspector();
    renderMail();
    updateControls();
    requestPaint();
}

function selectedNode() {
    return cluster?.nodes.find(node => node.id === selectedId);
}

function renderInspector() {
    const node = selectedNode();
    byId("inspector-empty").hidden = Boolean(node);
    byId("inspector-details").hidden = !node;
    byId("clear-focus").hidden = !node;
    if (!node) return;
    const role = roleOf(node);
    const lag = latestCommit() - node.commitIndex;
    text("detail-id", `Node ${node.id}`);
    text("detail-role", titleCase(role));
    byId("detail-role").dataset.role = role;
    text("detail-term", node.term);
    text("detail-commit", node.commitIndex);
    text("detail-lag", lag);
    byId("detail-lag").dataset.lag = String(lag > 0);
}

function relatedToFocus(mail) {
    return !selectedId || mail.from === selectedId || mail.to === selectedId;
}

function mailKind(mail) {
    if (!mail.delivered) return "dropped";
    if (mail.kind === "HEARTBEAT") return "heartbeat";
    if (mail.kind === "REQUEST_VOTE" || mail.kind === "VOTE_RESPONSE") return "vote";
    return "append";
}

function mailLabel(mail) {
    if (!mail.delivered) return "Mailbox unavailable";
    switch (mail.kind) {
        case "HEARTBEAT": return "Heartbeat";
        case "APPEND_ENTRIES": return `${mail.entries} ${mail.entries === 1 ? "entry" : "entries"} to replicate`;
        case "APPEND_RESPONSE": return mail.accepted ? "Append acknowledged" : "Append declined";
        case "REQUEST_VOTE": return "Vote requested";
        case "VOTE_RESPONSE": return mail.accepted ? "Vote granted" : "Vote denied";
        default: return "Peer message";
    }
}

function renderMail() {
    const latest = recentMail.filter(relatedToFocus).slice(-DISPLAYED_MAIL).reverse();
    byId("traffic-empty").hidden = latest.length > 0;
    text("traffic-empty", selectedId ? `Waiting for mail to or from node ${selectedId}.` : "Peer messages will appear here.");
    const rows = latest.map(mail => {
        const item = document.createElement("li");
        item.dataset.kind = mailKind(mail);
        const icon = document.createElement("span");
        icon.className = "mail-icon";
        icon.setAttribute("aria-hidden", "true");
        const summary = document.createElement("div");
        summary.className = "mail-summary";
        const route = document.createElement("strong");
        route.textContent = `${mail.from} → ${mail.to}`;
        const label = document.createElement("span");
        label.textContent = `${mailLabel(mail)} · T${mail.term}`;
        summary.append(route, label);
        const time = document.createElement("time");
        time.dateTime = new Date(mail.timestamp).toISOString();
        time.textContent = timeFormat.format(mail.timestamp);
        item.append(icon, summary, time);
        return item;
    });
    byId("traffic-list").replaceChildren(...rows);
}

function ingestTraffic(traffic) {
    if (epoch !== traffic.epoch || traffic.cursor < cursor) {
        flights = [];
        recentMail = [];
        skippedMail = 0;
    }
    epoch = traffic.epoch;
    cursor = traffic.cursor;
    const {messages, skipped} = traffic;
    skippedMail += skipped;
    if (messages.length) {
        recentMail = [...recentMail, ...messages].slice(-RECENT_MAIL_LIMIT);
        if (!paused && context && !document.hidden) {
            const now = performance.now();
            const oldestLive = Date.now() - LIVE_MAIL_WINDOW_MILLIS;
            for (const mail of messages) {
                if (mail.timestamp >= oldestLive) {
                    flights.push({mail, starts: now, duration: mail.delivered ? 400 : 300});
                }
            }
        }
    }
    text("traffic-count", `${cursor.toLocaleString()} total`);
    byId("traffic-gap").hidden = skippedMail === 0;
    text("traffic-gap", `${skippedMail} older messages expired from the traffic buffer.`);
    renderMail();
    requestPaint();
}

function requestPaint() {
    if (context && frame === null) frame = requestAnimationFrame(paint);
}

function paint(now) {
    frame = null;
    const {width, height, x, y, radius} = geometry;
    context.clearRect(0, 0, width, height);
    if (!radius) return;

    context.lineWidth = 1;
    context.strokeStyle = "#31455e";
    context.beginPath();
    context.arc(x, y, radius, 0, 2 * Math.PI);
    context.stroke();
    context.strokeStyle = "#25374e";
    context.setLineDash([2, 6]);
    context.beginPath();
    context.arc(x, y, Math.max(0, radius - 12), 0, 2 * Math.PI);
    context.stroke();
    context.setLineDash([]);

    for (const node of cluster?.nodes ?? []) {
        const position = positions.get(node.id);
        if (!position || node.joining) continue;
        const span = Math.min(0.22, Math.PI / cluster.nodes.length * 0.6);
        context.lineWidth = 3;
        context.strokeStyle = node.online ? "#4e9b8b" : "#7b5767";
        context.beginPath();
        context.arc(x, y, radius, position.angle - span, position.angle + span);
        context.stroke();
    }

    flights = flights.filter(flight => now - flight.starts < flight.duration);
    for (const flight of flights) {
        if (now < flight.starts) continue;
        drawEnvelope(flight.mail, (now - flight.starts) / flight.duration);
    }
    if (flights.length) requestPaint();
}

function drawEnvelope(mail, progress) {
    const from = positions.get(mail.from);
    const to = positions.get(mail.to);
    if (!from || !to) return;
    const dx = to.x - from.x;
    const dy = to.y - from.y;
    const travel = mail.delivered ? progress : progress * 0.73;
    const curve = Math.sin(Math.PI * travel) * 0.2;
    const x = from.x + dx * travel - dy * curve;
    const y = from.y + dy * travel + dx * curve;
    const kind = mailKind(mail);
    const opacity = relatedToFocus(mail) ? 1 : 0.28;
    context.save();
    context.globalAlpha = opacity * Math.min(1, (1 - progress) * (mail.delivered ? 9 : 3));
    context.translate(x, y);
    context.rotate(Math.atan2(dy, dx));
    context.fillStyle = mailColors[kind];
    context.fillRect(-6, -4, 12, 8);
    context.lineWidth = 1.2;
    context.strokeStyle = "#152334";
    context.beginPath();
    context.moveTo(-6, -4);
    context.lineTo(0, 0.5);
    context.lineTo(6, -4);
    context.stroke();
    context.restore();
}

function updateControls() {
    const node = selectedNode();
    byId("start-cluster").hidden = cluster?.started === true;
    byId("start-cluster").disabled = !connected || action !== null;
    byId("add-node").disabled = !connected || !cluster?.leaderId || action !== null;
    text("start-cluster", action === "start" ? "Starting…" : "Start cluster");
    text("add-label", action === "add" ? "Adding…" : "Add node");
    byId("node-action").disabled = !connected || !node || node.status === "STARTING" || action !== null;
    text("node-action", action === "lifecycle" ? "Working…" : node?.online ? "Suspend node" : "Activate node");
}

function updatePauseButton() {
    byId("pause-mail").setAttribute("aria-pressed", String(paused));
    text("pause-mail", paused ? "Resume mail" : "Pause mail");
}

async function performAction(kind, route, method, successMessage) {
    if (action || !connected) return;
    action = kind;
    updateControls();
    const feedback = byId("feedback");
    feedback.hidden = true;
    try {
        const response = await fetch(route, {method, signal: AbortSignal.timeout(6000)});
        const body = await response.text();
        if (!response.ok) {
            const detail = response.headers.get("content-type")?.includes("json")
                ? JSON.parse(body).detail
                : body;
            throw new Error(detail || `HTTP ${response.status}`);
        }
        feedback.dataset.state = "ok";
        text("feedback", successMessage(body.trim()));
    } catch (error) {
        feedback.dataset.state = "error";
        text("feedback", error.message || "The request could not be completed.");
    } finally {
        action = null;
        feedback.hidden = false;
        updateControls();
    }
}

byId("start-cluster").addEventListener("click", () =>
    performAction("start", "cluster", "POST", () => "Cluster started."));
byId("add-node").addEventListener("click", () =>
    performAction("add", "cluster/node", "POST", id => `Node ${id} joined the cluster.`));
byId("node-action").addEventListener("click", () => {
    const node = selectedNode();
    if (!node) return;
    const verb = node.online ? "suspend" : "activate";
    performAction("lifecycle", `cluster/node/${verb}/${encodeURIComponent(node.id)}`, "PUT",
        () => `Node ${node.id} ${verb === "suspend" ? "suspended" : "activated"}.`);
});
byId("clear-focus").addEventListener("click", () => focusNode(null));
byId("pause-mail").addEventListener("click", () => {
    paused = !paused;
    flights = [];
    updatePauseButton();
    requestPaint();
});
document.addEventListener("visibilitychange", () => {
    if (document.hidden) flights = [];
});
new ResizeObserver(layoutNodes).observe(stage);
updatePauseButton();
layoutNodes();

const stream = new EventSource("cluster/events");
stream.addEventListener("health", event => {
    cluster = JSON.parse(event.data);
    connected = true;
    setConnection("Live · SSE", "ok");
    renderSummary();
    renderNodes();
    renderInspector();
    renderMail();
    updateControls();
});
stream.addEventListener("traffic", event => ingestTraffic(JSON.parse(event.data)));
stream.addEventListener("error", () => {
    connected = false;
    const reconnecting = stream.readyState !== EventSource.CLOSED;
    setConnection(reconnecting ? "Reconnecting" : "Disconnected", "error");
    byId("health").dataset.state = "error";
    text("health", "Connection lost");
    byId("ring-center").dataset.state = "error";
    text("quorum-detail", cluster ? "Last known quorum" : "Waiting for the backend");
    text("traffic-count", "—");
    updateControls();
});
