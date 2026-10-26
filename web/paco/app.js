"use strict";

// The spec's tasks, as PACO would hold them. Each becomes one task entry in a run.
const SPEC_TASKS = [
	{ key: "orders-model", title: "Order model and totals",
		instruction: "Add an orders module with an Order dataclass and a function that totals its line items, plus a pytest test for it. Run the tests." },
	{ key: "refunds", title: "Refunds",
		instruction: "Add a refunds module with refund(order, amount) that never refunds more than the order total, plus pytest tests. Run the tests." },
	{ key: "invoice-csv", title: "CSV invoice lines",
		instruction: "Add a function that renders an order as CSV invoice lines, plus a pytest test. Run the tests." },
];

// What each "Run with" choice starts, and how its sign-in runs in the sandbox terminal.
const RUN_WITH = {
	"claude-plan": { label: "Claude Code · my Claude plan", agent: { kind: "claude_code", auth: "subscription" },
		login: "claude auth login --claudeai", linkHosts: ["claude.com", "claude.ai", "console.anthropic.com"] },
	"stub-keyless": { label: "Stub agent · no sign-in", agent: { kind: "stub" }, login: null,
		markers: " [stub:stream] [stub:slow] [stub:ask]" },
	"stub-plan": { label: "Stub agent · fake plan", agent: { kind: "stub", auth: "subscription", stub_in_session: true },
		login: "aidlc-stub-login --oauth", linkHosts: ["localhost"], markers: " [stub:stream] [stub:slow] [stub:ask]" },
};

const TERMINAL_STATES = new Set(["succeeded", "failed", "timed_out", "cancelled"]);
const STATE_LABEL = {
	queued: "queued", starting: "starting", awaiting_credential: "needs your Claude sign-in", working: "working",
	blocked: "blocked", idle: "waiting for you", closing: "closing", succeeded: "done", failed: "failed",
	timed_out: "timed out", cancelled: "cancelled",
};

const $ = (root, sel) => root.querySelector(sel);
const newId = () => crypto.randomUUID().replaceAll("-", "");
const chars = (s) => Array.from(s); // the protocol counts code points, never UTF-16 units

async function api(method, path, body, headers = {}) {
	const res = await fetch(`/api${path}`, {
		method, headers: { "Content-Type": "application/json", ...headers },
		body: body === undefined ? undefined : JSON.stringify(body),
	});
	const data = await res.json().catch(() => ({}));
	if (!res.ok) {
		const detail = typeof data.detail === "string" ? data.detail : JSON.stringify(data.detail ?? "");
		throw Object.assign(new Error(`${data.error ?? res.status}${detail ? `: ${detail}` : ""}`), { status: res.status });
	}
	return data;
}

// ---------------------------------------------------------------------------------------------- transcript

// Keyed items, so a replayed or resent frame updates in place instead of adding a copy.
class Transcript {
	constructor(el) {
		this.el = el;
		this.items = new Map();
	}

	upsert(key, render) {
		let node = this.items.get(key);
		const pinned = this.el.scrollHeight - this.el.scrollTop - this.el.clientHeight < 40;
		if (!node) {
			node = document.createElement("div");
			node.className = "item";
			this.items.set(key, node);
			this.el.append(node);
		}
		render(node);
		if (pinned) this.el.scrollTop = this.el.scrollHeight;
		return node;
	}

	// agent.text, agent.thought and their deltas: pieces of one block, addressed by code point offset.
	text(stream, kind, offset, piece) {
		const node = this.upsert(`s:${stream}`, (n) => {
			n.chars ??= [];
			const add = chars(piece);
			for (let i = 0; i < add.length; i++) n.chars[offset + i] = add[i];
			n.className = `item ${kind === "thought" ? "thought" : "text"}`;
		});
		let out = "", gap = false;
		for (let i = 0; i < node.chars.length; i++) {
			if (node.chars[i] === undefined) { if (!gap) out += "…"; gap = true; } else { out += node.chars[i]; gap = false; }
		}
		node.textContent = out;
	}
}

// ---------------------------------------------------------------------------------------------- live session

class LiveSession {
	constructor(card) {
		this.card = card;
		this.cursor = null;
		this.running = null;
		this.caps = null;
		this.settings = null;
		this.receipts = new Map();
		this.closed = false;
		this.retry = 0;
		this.catchingUp = false;
		this.listed = new Set(); // requests the snapshot says are still open
	}

	async open() {
		if (this.closed) return;
		let ticket;
		try {
			ticket = await api("POST", `/v1/tasks/${this.card.id}/live`, {});
		} catch (e) {
			if (e.status >= 400 && e.status < 500) return this.card.notice(`the live session is not available: ${e.message}`);
			return this.again(`ticket: ${e.message}`);
		}
		const ws = new WebSocket(ticket.url, "aidlc.session.v1");
		this.ws = ws;
		ws.onopen = () => {
			ws.send(JSON.stringify({ type: "auth", ticket: ticket.ticket }));
			ws.send(JSON.stringify({ type: "subscribe", after: this.cursor, client_id: `paco-web-${this.card.id}` }));
			this.retry = 0;
		};
		ws.onmessage = (m) => this.frame(JSON.parse(m.data));
		ws.onclose = (e) => {
			if (this.ws === ws) this.ws = null;
			if (e.code >= 4400 && e.code < 4500) return this.card.notice(`the live session refused this page (${e.code} ${e.reason})`);
			this.again("connection lost");
		};
	}

	again(why) {
		if (this.closed) return;
		const delay = Math.min(10000, 500 * 2 ** this.retry++);
		this.card.notice(`${why}; reconnecting`);
		setTimeout(() => this.open(), delay);
	}

	stop() {
		this.closed = true;
		this.ws?.close();
	}

	frame(f) {
		const t = this.card.transcript;
		switch (f.type) {
			case "snapshot": {
				const s = f.snapshot;
				this.caps = s.caps;
				this.settings = s.settings;
				this.running = s.running_turn;
				this.card.update(s.task);
				this.catchingUp = true;
				this.listed = new Set(s.requests.filter((r) => r.fate === "pending").map((r) => r.request_id));
				for (const r of s.requests) if (r.fate === "pending") this.request(r, true);
				break;
			}
			case "event":
				if (this.cursor !== null && f.id <= this.cursor) return;
				this.cursor = f.id;
				this.event(f);
				break;
			case "delta":
				t.text(f.stream, f.kind, f.offset, f.text);
				break;
			case "synced":
				this.cursor = Math.max(this.cursor ?? 0, f.high_water);
				this.catchingUp = false;
				this.card.notice("");
				break;
			case "state":
				this.card.update(f.task);
				break;
			case "receipt": {
				const done = this.receipts.get(f.id);
				this.receipts.delete(f.id);
				if (!f.ok) this.card.notice(`${f.error}: ${f.detail}`);
				done?.(f);
				break;
			}
			case "error":
				// lagged: the server skipped to its snapshot, and synced moves the cursor past the gap.
				this.card.notice(f.code === "lagged" ? "older events were skipped; the session view starts here" : `session error: ${f.code} ${f.detail}`);
				break;
		}
		this.card.controls();
	}

	event(f) {
		const t = this.card.transcript, d = f.data;
		switch (f.event) {
			case "turn.started":
				this.running = f.turn_no;
				t.upsert(`turn:${f.turn_no}`, (n) => { n.className = "item turn-mark"; n.textContent = `Turn ${f.turn_no}`; });
				break;
			case "turn.finished":
				if (this.running === f.turn_no) this.running = null;
				t.upsert(`end:${f.turn_no}`, (n) => {
					n.className = `item note${d.status === "succeeded" ? "" : " bad"}`;
					const files = d.files_changed ? ` · ${d.files_changed} file${d.files_changed === 1 ? "" : "s"} changed` : "";
					n.textContent = `Turn ${f.turn_no} ${d.status}${d.reason ? ` (${d.reason})` : ""}${files}`;
				});
				break;
			case "user.message":
				t.upsert(`u:${f.id}`, (n) => {
					n.className = "item user";
					n.innerHTML = "";
					const who = document.createElement("small");
					who.textContent = d.source === "steer" ? `${d.actor} · steer` : d.actor;
					n.append(who, document.createTextNode(d.text));
				});
				break;
			case "agent.text":
			case "agent.thought":
				t.text(d.stream, f.event === "agent.thought" ? "thought" : "text", d.offset, d.text);
				break;
			case "agent.tool_call":
				this.tool(d);
				break;
			case "agent.plan":
				t.upsert(`plan:${f.turn_no}`, (n) => {
					n.className = "item note";
					n.textContent = `Plan: ${d.entries.map((e) => `${e.status === "completed" ? "✓" : "·"} ${e.content}`).join("  ")}`;
				});
				break;
			case "request.opened":
				this.request({ ...d, turn_no: f.turn_no }, !this.catchingUp || this.listed.has(d.request_id));
				break;
			case "request.resolved":
				this.request({ request_id: d.request_id, kind: "permission", title: "a request" }, false);
				this.settle(d.request_id, `${d.outcome} by ${d.by === "person" ? d.actor : d.by}`);
				break;
			case "agent.restarted":
				t.upsert(`x:${f.id}`, (n) => { n.className = "item note"; n.textContent = `Agent restarted: ${d.reason}`; });
				break;
			case "runner.error":
				t.upsert(`x:${f.id}`, (n) => { n.className = "item note bad"; n.textContent = `Runner: ${d.message ?? JSON.stringify(d)}`; });
				break;
			case "session.settings":
				if (d.applied) this.settings = d.settings;
				break;
		}
	}

	tool(d) {
		this.card.transcript.upsert(`t:${d.tool_call_id}`, (n) => {
			n.className = "item tool";
			const open = $(n, "details")?.open ?? false;
			n.innerHTML = "";
			const box = document.createElement("details");
			box.open = open;
			const head = document.createElement("summary");
			head.textContent = d.title;
			const status = document.createElement("span");
			status.className = "status";
			status.textContent = `${d.kind} · ${d.status.replace("_", " ")}`;
			head.append(status);
			box.append(head);
			const body = [d.input_summary, ...d.content.map((c) => (c.type === "diff" ? `--- ${c.path}\n${c.new_text}` : c.text))]
				.filter(Boolean).join("\n\n");
			if (body) {
				const pre = document.createElement("pre");
				pre.textContent = body;
				box.append(pre);
			}
			n.append(box);
		});
	}

	settle(requestId, text) {
		this.card.transcript.upsert(`r:${requestId}`, (n) => {
			n.classList.add("done");
			$(n, ".buttons")?.remove();
			$(n, ".fields")?.remove();
			$(n, ".outcome").textContent = text;
		});
	}

	// open: whether a person can still answer it. A request replayed during catch-up that the snapshot does not list
	// as pending was answered or expired while this page was away.
	request(r, open) {
		this.card.transcript.upsert(`r:${r.request_id}`, (n) => {
			if (n.dataset.built) return;
			n.dataset.built = "1";
			n.className = "item request";
			const ask = document.createElement("div");
			ask.className = "ask";
			ask.textContent = r.kind === "question" ? r.title : `The agent wants to: ${r.title}`;
			const outcome = document.createElement("div");
			outcome.className = "outcome note";
			n.append(ask, outcome);
			if (!open) {
				n.classList.add("done");
				outcome.textContent = "no longer open";
				return;
			}
			if (r.kind === "question") return this.question(n, r);
			const buttons = document.createElement("div");
			buttons.className = "buttons";
			const choices = [["allow_once", "Allow once"], ["deny", "Deny"]];
			if (r.rule_prefix) choices.splice(1, 0, ["allow_always", `Always allow “${r.rule_prefix}”`]);
			for (const [decision, label] of choices) {
				const b = document.createElement("button");
				b.type = "button";
				b.textContent = label;
				if (decision === "allow_once") b.className = "primary";
				b.onclick = () => {
					buttons.querySelectorAll("button").forEach((x) => (x.disabled = true));
					this.command({ kind: "answer", request_id: r.request_id, decision }, (rc) => {
						if (!rc.ok) buttons.querySelectorAll("button").forEach((x) => (x.disabled = false));
					});
				};
				buttons.append(b);
			}
			n.append(buttons);
		});
	}

	question(n, r) {
		const form = document.createElement("form");
		form.className = "fields";
		const props = r.question_schema?.properties ?? {};
		for (const name of Object.keys(props)) {
			const label = document.createElement("label");
			label.textContent = `${props[name].title ?? name} `;
			const input = document.createElement("input");
			input.name = name;
			if (props[name].type === "boolean") input.type = "checkbox";
			if (props[name].type === "number" || props[name].type === "integer") input.type = "number";
			label.append(input);
			form.append(label);
		}
		const submit = document.createElement("button");
		submit.textContent = "Answer";
		form.append(submit);
		form.onsubmit = (e) => {
			e.preventDefault();
			const values = {};
			for (const input of form.querySelectorAll("input")) {
				const type = props[input.name].type;
				values[input.name] = type === "boolean" ? input.checked : type === "number" || type === "integer" ? Number(input.value) : input.value;
			}
			this.command({ kind: "answer", request_id: r.request_id, decision: "answer", values });
		};
		n.append(form);
	}

	command(cmd, done) {
		if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return this.card.notice("not connected to the session yet");
		const id = newId();
		if (done) this.receipts.set(id, done);
		this.ws.send(JSON.stringify({ type: "command", id, cmd }));
	}
}

// ---------------------------------------------------------------------------------------------- connect Claude

// Drives the vendor's own sign-in in the task's sandbox terminal. The code you paste goes to that CLI as keystrokes
// through the terminal relay, never to PACO's API, so the sign-in is created and kept only in the sandbox.
class Connect {
	constructor(card, recipe) {
		this.card = card;
		this.recipe = recipe;
		this.el = $(card.el, ".connect");
		this.phase = "idle"; // idle -> opening -> waiting_link -> waiting_code -> code_sent -> connected | failed
		$(this.el, ".connect-start").onclick = () => this.start();
		$(this.el, ".code-form").onsubmit = (e) => { e.preventDefault(); this.submit(); };
	}

	status(text) {
		$(this.el, ".connect-status").textContent = text;
	}

	steps(link, code) {
		$(this.el, ".step-link").hidden = !link;
		$(this.el, ".step-code").hidden = !code;
	}

	async start() {
		this.ws?.close(1000);
		this.output = "";
		this.decoder = new TextDecoder();
		this.masks = [];
		this.sentAt = 0;
		clearTimeout(this.settling);
		this.settling = null;
		this.phase = "opening";
		this.steps(false, false);
		$(this.el, ".connect-start").disabled = true;
		this.status("Opening the sandbox terminal…");
		let t;
		try {
			t = await api("POST", `/v1/tasks/${this.card.id}/terminal`, { mode: "control" });
		} catch (e) {
			return this.fail(`the terminal was refused: ${e.message}`);
		}
		const ws = new WebSocket(t.url);
		ws.binaryType = "arraybuffer";
		this.ws = ws;
		ws.onopen = () => {
			ws.send(JSON.stringify({ type: "auth", ticket: t.ticket }));
			ws.send(JSON.stringify({ type: "resize", cols: 400, rows: 50 })); // wide, so the link prints on one line
			// Ctrl-C first: an earlier attempt's CLI may still wait at its paste prompt and would take the command as a code.
			this.type("\x03");
			setTimeout(() => this.type(`${this.recipe.login}\r`), 400);
			this.phase = "waiting_link";
			this.status("Starting the sign-in in the sandbox…");
		};
		ws.onmessage = (m) => this.receive(m.data);
		ws.onclose = (e) => {
			if (this.ws !== ws || ["connected", "failed"].includes(this.phase)) return;
			const why = e.code === 4409 ? "another terminal of yours controls this sandbox's shell; close it and try again"
				: `the terminal closed (${e.code}${e.reason ? ` ${e.reason}` : ""})`;
			this.fail(why);
		};
	}

	type(text) {
		const bytes = new TextEncoder().encode(text);
		const frame = new Uint8Array(bytes.length + 1);
		frame.set(bytes, 1); // byte 0 stays 0x00: stdin
		this.ws?.send(frame);
	}

	receive(data) {
		if (typeof data === "string") {
			const msg = JSON.parse(data);
			if (msg.type === "error") this.fail(msg.error || msg.code);
			return;
		}
		const bytes = new Uint8Array(data);
		if (bytes[0] !== 1 && bytes[0] !== 2) return; // 0x03 is replayed history from before this attempt
		this.output += this.decoder.decode(bytes.subarray(1), { stream: true });
		const raw = this.output.slice(this.output.lastIndexOf(this.recipe.login));
		const clean = plain(raw);
		let shown = plain(this.output);
		for (const code of this.masks) shown = shown.replaceAll(code, "[code]"); // the terminal echoes what you paste
		$(this.el, ".connect-log pre").textContent = shown.slice(-4000);

		if (this.phase === "waiting_link") {
			const link = signInLink(raw, this.recipe.linkHosts);
			if (link) {
				$(this.el, ".link").href = link;
				this.phase = "waiting_code";
				this.steps(true, false);
				this.status("Sign in on Anthropic's page, then paste the code it shows you.");
			} else if (clean.includes("\n") && /[$#]\s*$/.test(clean)) {
				const said = clean.split("\n").slice(1, -1).join(" ").trim();
				return this.fail(`the sign-in command ended without a sign-in link${said ? `: ${said}` : ""}`);
			} else if (/visit:\s*\S/.test(clean)) {
				return this.fail("the sign-in link does not point at Anthropic, so PACO will not show it");
			}
		}
		if (this.phase === "waiting_code" && /Paste code here/.test(clean)) this.steps(true, true);
		if (this.phase === "code_sent") {
			const after = clean.slice(this.sentAt);
			// The task view says when a sign-in counts. Here only a CLI that gave up, back at the shell, needs a new attempt.
			if (after.includes("\n") && /[$#]\s*$/.test(after) && !this.settling) {
				// The CLI is back at the shell after success too. The runner reports a sign-in within a few seconds.
				this.status("The sign-in finished in the sandbox. Waiting for the session to see it…");
				this.settling = setTimeout(() => {
					if (this.phase === "code_sent" && !this.card.signedIn()) {
						this.fail("the session saw no sign-in. Start again and use the newest code");
					}
				}, SIGN_IN_GRACE_MS);
			}
		}
	}

	submit() {
		const input = $(this.el, ".code");
		const code = input.value.trim();
		if (!code || this.phase !== "waiting_code") return;
		this.masks.push(code);
		this.sentAt = plain(this.output.slice(this.output.lastIndexOf(this.recipe.login))).length;
		this.type(`${code}\r`);
		input.value = "";
		this.phase = "code_sent";
		this.steps(true, false);
		this.status("Code sent to the sandbox. Waiting for the session to see the sign-in…");
	}

	signedIn() {
		if (this.phase === "idle" || this.phase === "connected") return;
		this.phase = "connected";
		this.status("Connected. The agent is starting.");
		this.ws?.close(1000);
	}

	fail(why) {
		this.phase = "failed";
		this.steps(false, false);
		this.status(`Could not connect: ${why}`);
		$(this.el, ".connect-start").disabled = false;
		this.ws?.close(1000);
	}
}

const SIGN_IN_GRACE_MS = 20000; // the runner checks for a sign-in every few seconds, then the reconciler ticks
const OSC = /\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)/g;
const CSI = /\x1b\[[0-9;?]*[ -/]*[@-~]/g;

function plain(text) {
	return text.replace(OSC, "").replace(CSI, "").replace(/\r/g, "");
}

// The link from the CLI's OSC 8 hyperlink (whole even when the terminal wraps it), else after "visit:", and only
// when it points at one of the recipe's hosts: anything in the sandbox could print a link.
function signInLink(raw, hosts) {
	const osc = raw.match(/\x1b\]8;[^;\x07\x1b]*;(https?:\/\/[^\x07\x1b]+)(?:\x07|\x1b\\)/);
	const text = plain(raw).match(/visit:\s*(https?:\/\/\S+)/);
	const candidate = osc?.[1] ?? text?.[1];
	if (!candidate) return null;
	try {
		const url = new URL(candidate);
		const local = url.hostname === "localhost" && url.pathname === "/stub-oauth";
		const allowed = hosts.includes(url.hostname) && (url.protocol === "https:" || local);
		return allowed ? url.href : null;
	} catch {
		return null;
	}
}

// ---------------------------------------------------------------------------------------------- task card

class TaskCard {
	constructor(task, specTask, runWith) {
		this.id = task.id;
		this.spec = specTask;
		this.runWith = runWith;
		this.el = document.getElementById("card").content.firstElementChild.cloneNode(true);
		$(this.el, ".title").textContent = specTask.title;
		this.transcript = new Transcript($(this.el, ".transcript"));
		this.connect = runWith.login ? new Connect(this, runWith) : null;
		this.session = new LiveSession(this);
		this.wire();
		this.update(task);
		document.getElementById("sessions").prepend(this.el);
		this.session.open();
	}

	wire() {
		const form = $(this.el, ".composer"), box = $(form, "textarea");
		const send = (dispatch) => {
			const text = box.value.trim();
			if (!text) return;
			this.session.command({ kind: "send", text, dispatch }, (rc) => { if (rc.ok) box.value = ""; });
		};
		form.onsubmit = (e) => { e.preventDefault(); send("queue"); };
		box.onkeydown = (e) => { if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) { e.preventDefault(); send("queue"); } };
		$(form, ".steer").onclick = () => send("steer");
		$(form, ".interrupt").onclick = () => this.session.command({ kind: "interrupt" });
		$(form, ".mode").onchange = (e) => this.session.command({ kind: "configure", mode: e.target.value });
		$(form, ".close-session").onclick = async () => {
			try { await api("POST", `/v1/tasks/${this.id}/close`); } catch (e) { this.notice(e.message); }
		};
	}

	update(task) {
		this.task = task;
		const chip = $(this.el, ".chip");
		chip.dataset.state = task.state;
		chip.textContent = STATE_LABEL[task.state] ?? task.state;
		const head = task.branch ? ` · ${task.branch.name} @ ${task.branch.head_sha.slice(0, 7)}` : "";
		$(this.el, ".meta").textContent = `${this.spec.key} · ${this.runWith.label}${head}`;
		const needsSignIn = task.state === "awaiting_credential" && this.connect !== null;
		$(this.el, ".connect").hidden = !needsSignIn && this.connect?.phase !== "code_sent";
		if (!needsSignIn && this.connect && ["waiting_code", "code_sent", "waiting_link"].includes(this.connect.phase)) {
			this.connect.signedIn();
			$(this.el, ".connect").hidden = true;
		}
		if (TERMINAL_STATES.has(task.state)) {
			this.notice(task.reason ? `${task.state}: ${task.reason}` : "");
			this.session.stop();
		}
		this.controls();
	}

	controls() {
		const form = $(this.el, ".composer");
		const live = this.session.caps && !TERMINAL_STATES.has(this.task.state) && this.task.state !== "awaiting_credential";
		form.hidden = !live;
		if (!live) return;
		const running = this.session.running !== null;
		$(form, ".steer").hidden = !(running && this.session.caps.steer);
		$(form, ".interrupt").hidden = !running;
		$(form, ".send").textContent = running ? "Queue next" : "Send";
		const mode = $(form, ".mode");
		const modes = this.session.caps.modes;
		if (mode.options.length !== modes.length) {
			mode.innerHTML = "";
			for (const m of ["ask", "edits", "plan", "auto"].filter((x) => modes.includes(x))) mode.add(new Option(`mode: ${m}`, m));
		}
		if (this.session.settings && document.activeElement !== mode) mode.value = this.session.settings.mode;
	}

	signedIn() {
		return this.task.state !== "awaiting_credential";
	}

	notice(text) {
		$(this.el, ".notice").textContent = text;
	}
}

// ---------------------------------------------------------------------------------------------- page

function renderTasks() {
	const box = document.getElementById("tasks");
	box.innerHTML = "<legend>Tasks</legend>";
	for (const t of SPEC_TASKS) {
		const label = document.createElement("label");
		label.className = "task";
		label.innerHTML = `<input type="checkbox" name="task"><b></b><span></span>`;
		$(label, "input").value = t.key;
		$(label, "b").textContent = t.title;
		$(label, "span").textContent = t.instruction;
		box.append(label);
	}
	$(box, "input").checked = true;
}

async function run(e) {
	e.preventDefault();
	const form = e.target, err = document.getElementById("run-error");
	err.hidden = true;
	const runWith = RUN_WITH[new FormData(form).get("agent")];
	const picked = SPEC_TASKS.filter((t) => new FormData(form).getAll("task").includes(t.key));
	if (!picked.length) {
		err.textContent = "Pick at least one task.";
		err.hidden = false;
		return;
	}
	const button = document.getElementById("run");
	button.disabled = true;
	try {
		const body = {
			tasks: picked.map((t) => ({
				key: t.key, repo: { name: "demo" }, instruction: t.instruction + (runWith.markers ?? ""),
				verify_commands: ["python -m pytest -q"], interactive: true, agent: runWith.agent,
			})),
		};
		const created = await api("POST", "/v1/runs", body, { "Idempotency-Key": `paco-${newId()}` });
		document.getElementById("empty").hidden = true;
		for (const task of created.tasks) new TaskCard(task, picked.find((t) => t.key === task.key), runWith);
	} catch (x) {
		err.textContent = `Could not start the run: ${x.message}`;
		err.hidden = false;
	} finally {
		button.disabled = false;
	}
}

renderTasks();
document.getElementById("run-form").onsubmit = run;
fetch("/whoami").then((r) => r.json()).then((w) => { document.getElementById("who").textContent = `signed in as ${w.actor}`; });
