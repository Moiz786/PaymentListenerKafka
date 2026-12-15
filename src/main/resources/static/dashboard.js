"use strict";

const get = id => document.getElementById(id);
const form = get("transfer");
const money = (amount, currency) => new Intl.NumberFormat(undefined, { style: "currency", currency }).format(amount);
const time = value => new Date(value).toLocaleString();
const route = row => row.accountFrom + " → " + row.accountTo;
let samples = [];
let publishingSamples = false;

async function api(path, method = "GET", body) {
    const options = { method, cache: "no-store" };
    if (body !== undefined) {
        options.headers = { "Content-Type": "application/json" };
        options.body = JSON.stringify(body);
    }
    const response = await fetch("/api" + path, options);
    if (!response.ok) {
        throw new Error("Request failed (" + response.status + ").");
    }
    return response.json();
}

function tableRow(values) {
    const row = document.createElement("tr");
    for (const value of values) {
        const cell = row.insertCell();
        if (value instanceof Node) {
            cell.append(value);
        } else {
            cell.textContent = value;
        }
    }
    return row;
}

function fillTable(id, rows, empty, columnCount) {
    if (rows.length === 0) {
        const placeholder = tableRow([empty]);
        placeholder.cells[0].colSpan = columnCount;
        rows = [placeholder];
    }
    get(id).replaceChildren(...rows);
}

function renderAccounts(accounts) {
    const cards = accounts.map(account => {
        const card = document.createElement("div");
        const balance = document.createElement("strong");
        balance.textContent = money(account.balance, account.currency);
        card.append(account.id, balance);
        return card;
    });
    get("balances").replaceChildren(...cards);
    for (const [index, name] of ["accountFrom", "accountTo"].entries()) {
        const select = form.elements.namedItem(name);
        const current = select.value;
        const ids = accounts.map(account => account.id);
        if (Array.from(select.options, option => option.value).join() !== ids.join()) {
            select.replaceChildren(...ids.map(id => new Option(id, id)));
            select.value = ids.includes(current) ? current : (ids[index] || "");
        }
    }
    if (get("send-transfer").dataset.busy !== "true") {
        get("send-transfer").disabled = accounts.length < 2;
    }
}

function renderCircuit(circuit) {
    const state = get("circuit-state");
    const statuses = {
        CIRCUIT_OPEN: "Tripped · transfers blocked",
        LISTENING: "Listening",
        STOPPED: "Listener stopped",
        AWAITING_PARTITIONS: "Awaiting Kafka assignment"
    };
    const label = circuit.state + " · " + statuses[circuit.listenerStatus];
    if (state.textContent !== label) {
        state.textContent = label;
    }
    state.dataset.state = circuit.state;
    document.querySelector('[data-circuit="probe"]').disabled = circuit.state !== "OPEN";
}

async function refresh() {
    try {
        const { counts, circuit, report } = await api("/dashboard");
        get("connection").textContent = "Live · updates every 1.5 s";
        for (const [key, count] of Object.entries({ ...counts, committed: report.committed })) {
            get(key).textContent = count.toLocaleString();
        }
        renderCircuit(circuit);
        renderAccounts(report.accounts);
        fillTable("ledger", report.ledger.map(row => tableRow([
            row.txId, route(row), money(row.amount, row.currency), row.txType, row.description, time(row.committedAt)
        ])), "No transfers committed yet.", 6);
        fillTable("audits", report.audits.map(row => tableRow([
            row.txId, row.action, time(row.recordedAt)
        ])), "No processing attempts yet.", 3);
    } catch {
        get("connection").textContent = "Dashboard unavailable · retrying";
    } finally {
        setTimeout(refresh, 1500);
    }
}

function sampleChecks() {
    return Array.from(get("samples").querySelectorAll("input"));
}

function updateSampleControls() {
    const selected = sampleChecks().filter(input => input.checked).length;
    get("select-all").checked = samples.length > 0 && selected === samples.length;
    get("select-all").indeterminate = selected > 0 && selected < samples.length;
    get("select-all").disabled = samples.length === 0 || publishingSamples;
    get("publish-selected").disabled = selected === 0 || publishingSamples;
    get("publish-all").disabled = samples.length === 0 || publishingSamples;
}

async function loadSamples() {
    const previous = new Set(sampleChecks().filter(input => input.checked).map(input => input.value));
    samples = await api("/samples");
    fillTable("samples", samples.map(sample => {
        const check = document.createElement("input");
        check.type = "checkbox";
        check.value = sample.txId;
        check.checked = previous.has(sample.txId);
        check.setAttribute("aria-label", "Select " + sample.txId);
        return tableRow([check, sample.txId + " · " + sample.description, route(sample),
            money(sample.amount, sample.currency), sample.shouldFail ? "Failure" : "Commit"]);
    }), "No sample transactions available.", 5);
    updateSampleControls();
}

async function runAction(button, action) {
    button.disabled = true;
    button.dataset.busy = "true";
    get("action-status").textContent = "Working…";
    try {
        get("action-status").textContent = await action();
    } catch (error) {
        get("action-status").textContent = error.message;
    } finally {
        button.disabled = false;
        delete button.dataset.busy;
    }
}

async function publishSamples(button, selectedOnly) {
    publishingSamples = true;
    updateSampleControls();
    await runAction(button, async () => {
        const selection = selectedOnly
            ? { ids: sampleChecks().filter(input => input.checked).map(input => input.value) }
            : undefined;
        const results = await api("/samples/publish", "POST", selection);
        const rejected = results.filter(result => !result.published).map(result => result.sampleId);
        const count = results.length - rejected.length;
        const message = count + " of " + results.length + " events acknowledged by Kafka.";
        return rejected.length ? message + " Publish failed for " + rejected.join(", ") + "." : message;
    });
    publishingSamples = false;
    updateSampleControls();
}

get("samples").addEventListener("change", updateSampleControls);
get("select-all").addEventListener("change", event => {
    for (const check of sampleChecks()) {
        check.checked = event.target.checked;
    }
    updateSampleControls();
});
get("load-samples").addEventListener("click", event => runAction(event.currentTarget, async () => {
    await loadSamples();
    return "Loaded " + samples.length + " sample rows.";
}));
get("publish-selected").addEventListener("click", event => publishSamples(event.currentTarget, true));
get("publish-all").addEventListener("click", event => publishSamples(event.currentTarget, false));

form.addEventListener("submit", event => {
    event.preventDefault();
    const transfer = Object.fromEntries(new FormData(form));
    transfer.shouldFail = form.elements.namedItem("shouldFail").checked;
    runAction(get("send-transfer"), async () => {
        const result = await api("/transactions", "POST", transfer);
        return "Kafka acknowledged " + result.txId + ".";
    });
});

for (const button of document.querySelectorAll("[data-circuit]")) {
    button.addEventListener("click", async () => {
        await runAction(button, async () => {
            const circuit = await api("/circuit/" + button.dataset.circuit, "POST");
            renderCircuit(circuit);
            return "Circuit is " + circuit.state + ".";
        });
        if (button.dataset.circuit === "probe" && get("circuit-state").dataset.state !== "OPEN") {
            button.disabled = true;
        }
    });
}

get("triage-form").addEventListener("submit", async event => {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    const button = get("ask-triage");
    const status = get("triage-status");
    const answer = get("triage-answer");
    const evidence = get("triage-evidence");
    get("triage-result").hidden = false;
    button.disabled = true;
    status.textContent = "Checking transaction evidence…";
    answer.textContent = "";
    evidence.replaceChildren();
    try {
        const result = await api("/ai/triage", "POST", {
            question: data.get("question").trim(),
            reference: data.get("reference").trim() || null
        });
        const source = { AI: "AI summary", DISABLED: "AI disabled", FALLBACK: "Recorded evidence" };
        status.textContent = source[result.source] + " · AI circuit " + result.aiCircuit;
        answer.textContent = result.answer;
        const rows = result.evidence.map(item => {
            const row = document.createElement("li");
            row.textContent = (item.txId || "Unknown transaction") + " · " + item.outcome + " · " + item.reason;
            if (item.insight?.flagForReview) {
                row.textContent += " · Flagged for review";
            }
            return row;
        });
        if (rows.length === 0) {
            const row = document.createElement("li");
            row.textContent = "No matching failures in recent transaction history.";
            rows.push(row);
        }
        evidence.replaceChildren(...rows);
    } catch (error) {
        status.textContent = error.message;
    } finally {
        button.disabled = false;
    }
});

loadSamples().catch(error => { get("action-status").textContent = error.message; });
refresh();
