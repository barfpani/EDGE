const API_BASE = "http://localhost:8080";

let selectedMachine = null;

function qs(selector) {
  return document.querySelector(selector);
}

function logTo(containerSelector, message, data = null) {
  const box = qs(containerSelector);
  const item = document.createElement("div");
  item.className = "log-item";
  item.textContent = data
    ? `${message}\n${JSON.stringify(data, null, 2)}`
    : message;
  box.prepend(item);
}

function statusText(value) {
  switch (Number(value)) {
    case 0: return "RUNNING";
    case 1: return "IDLE";
    case 2: return "BREAKDOWN";
    case 3: return "SUSPENSION";
    default: return `UNKNOWN(${value})`;
  }
}

function escapeHtml(value) {
  return String(value)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#039;");
}

async function api(path, options = {}) {
  const res = await fetch(`${API_BASE}${path}`, {
    headers: { "Content-Type": "application/json" },
    ...options,
  });

  let data = null;
  try {
    data = await res.json();
  } catch (_) {}

  if (!res.ok) {
    throw new Error(data?.error || `HTTP ${res.status}`);
  }

  return data;
}

async function pingServer() {
  try {
    await api("/ping");
    qs("#status_server").textContent = "SERVER - ONLINE";
  } catch (err) {
    qs("#status_server").textContent = "SERVER - OFFLINE";
    logTo("#response_body", `Ping failed: ${err.message}`);
  }
}

async function loadMachines() {
  try {
    const data = await api("/machines");
    const tbody = qs("#machines_table tbody");
    tbody.innerHTML = "";

    data.forEach((machine) => {
      const tr = document.createElement("tr");
      if (selectedMachine === machine.serial) {
        tr.classList.add("selected");
      }

      tr.innerHTML = `
        <td>${escapeHtml(machine.serial)}</td>
        <td>${escapeHtml(statusText(machine.status))}</td>
      `;

      tr.addEventListener("click", async () => {
        selectedMachine = machine.serial;
        qs("#status_selected").textContent = `SELECTED - ${machine.serial}`;
        await loadMachineDetails(machine.serial);
        await loadMachines();
      });

      tbody.appendChild(tr);
    });
  } catch (err) {
    logTo("#updates_body", `Machine load failed: ${err.message}`);
  }
}

async function loadMachineDetails(machineId) {
  try {
    const data = await api(`/machines/${machineId}`);
    const detailBox = qs("#machine_detail_box");

    detailBox.innerHTML = `
      <div class="detail-row"><strong>Machine ID:</strong> ${escapeHtml(data.machine_id)}</div>
      <div class="detail-row"><strong>Machine Serial:</strong> ${escapeHtml(data.machine_serial)}</div>
      <div class="detail-row"><strong>Name:</strong> ${escapeHtml(data.machine_name)}</div>
      <div class="detail-row"><strong>Controller:</strong> ${escapeHtml(data.controller_serial)}</div>
      <div class="detail-row"><strong>Status:</strong> ${escapeHtml(statusText(data.status))}</div>
      <div class="detail-row"><strong>Production Count:</strong> ${escapeHtml(data.production_count)}</div>
      <div class="detail-row"><strong>Cycle Time:</strong> ${escapeHtml(data.cycle_time_ms)}</div>
      <div class="detail-row"><strong>Product ID:</strong> ${escapeHtml(data.product_id ?? "null")}</div>
      <div class="detail-row"><strong>Operation ID:</strong> ${escapeHtml(data.operation_id ?? "null")}</div>
      <div class="detail-row"><strong>Operator ID:</strong> ${escapeHtml(data.operator_id ?? "null")}</div>
    `;
  } catch (err) {
    logTo("#updates_body", `Machine detail failed: ${err.message}`);
  }
}

async function loadMqttFeed() {
  try {
    const data = await api("/mqtt/messages");
    const box = qs("#mqtt_feed");
    box.innerHTML = "";

    [...data].reverse().forEach((msg) => {
      const item = document.createElement("div");
      item.className = "mqtt-item";
      item.innerHTML = `
        <div class="mqtt-topic">${escapeHtml(msg.kind)} | ${escapeHtml(msg.machine_serial || "-")} | ${escapeHtml(msg.topic)}</div>
        <div class="mqtt-payload">${escapeHtml(msg.payload)}</div>
      `;
      box.appendChild(item);
    });
  } catch (err) {
    logTo("#updates_body", `MQTT feed failed: ${err.message}`);
  }
}

function activeMachineOrThrow(inputId) {
  const value = qs(inputId).value.trim();
  if (!value) {
    throw new Error("Machine serial is required");
  }
  return value;
}

function positiveIntegerFromInputOrThrow(inputId, fieldLabel) {
  const rawValue = qs(inputId).value.trim();
  const parsed = Number(rawValue);
  if (!Number.isInteger(parsed) || parsed < 1) {
    throw new Error(`${fieldLabel} must be a positive integer`);
  }
  return parsed;
}

async function submitJson(path, payload) {
  const data = await api(path, {
    method: "POST",
    body: JSON.stringify(payload),
  });
  logTo("#response_body", "Request success", data);
  await loadMachines();
  await loadMqttFeed();
}

async function submitPut(path, payload) {
  const data = await api(path, {
    method: "PUT",
    body: JSON.stringify(payload),
  });
  logTo("#response_body", "Request success", data);
  await loadMachines();
  await loadMqttFeed();
}

function wireAccordions() {
  document.querySelectorAll(".accordion").forEach((button) => {
    button.addEventListener("click", () => {
      button.classList.toggle("active");
      const panel = button.nextElementSibling;
      panel.style.maxHeight = panel.style.maxHeight
        ? null
        : `${panel.scrollHeight}px`;
    });
  });
}

function wireTabs() {
  const obsTabs = document.querySelectorAll("#tabs_observation .tab");
  const views = {
    machines: qs("#view_machines"),
    mqtt: qs("#view_mqtt"),
    machine_detail: qs("#view_machine_detail"),
  };

  obsTabs.forEach((tab) => {
    tab.addEventListener("click", () => {
      obsTabs.forEach((t) => t.classList.remove("selected"));
      tab.classList.add("selected");

      Object.values(views).forEach((view) => view.classList.remove("active"));
      views[tab.dataset.view].classList.add("active");
    });
  });
}

function wireForms() {
  qs("#form_change_product").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const machine = activeMachineOrThrow("#product_machine_id");
      const newProductId = positiveIntegerFromInputOrThrow("#new_product_id", "Product ID");
      await submitPut(`/machines/${machine}/product`, { new_product_id: newProductId });
    } catch (err) {
      logTo("#response_body", `Product change failed: ${err.message}`);
    }
  });

  qs("#form_change_operation").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const machine = activeMachineOrThrow("#operation_machine_id");
      const newOperationId = positiveIntegerFromInputOrThrow("#new_operation_id", "Operation ID");
      await submitPut(`/machines/${machine}/operation`, { new_operation_id: newOperationId });
    } catch (err) {
      logTo("#response_body", `Operation change failed: ${err.message}`);
    }
  });

  qs("#form_change_operator").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const machine = activeMachineOrThrow("#operator_machine_id");
      const newOperatorId = positiveIntegerFromInputOrThrow("#new_operator_id", "Operator ID");
      await submitPut(`/machines/${machine}/operator`, { new_operator_id: newOperatorId });
    } catch (err) {
      logTo("#response_body", `Operator change failed: ${err.message}`);
    }
  });

  qs("#form_suspend_machine").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const machine = activeMachineOrThrow("#suspend_machine_id");
      await submitJson(`/machines/${machine}/suspend`, {
        operator_id: positiveIntegerFromInputOrThrow("#suspend_operator_id", "Operator ID"),
        reason: qs("#suspend_reason").value.trim(),
      });
    } catch (err) {
      logTo("#response_body", `Suspend failed: ${err.message}`);
    }
  });

  qs("#form_pull_suspension").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const machine = activeMachineOrThrow("#pull_susp_machine_id");
      await submitJson(`/machines/${machine}/pull_suspension`, {
        product_id: positiveIntegerFromInputOrThrow("#pull_susp_product_id", "Product ID"),
        operation_id: positiveIntegerFromInputOrThrow("#pull_susp_operation_id", "Operation ID"),
        operator_id: positiveIntegerFromInputOrThrow("#pull_susp_operator_id", "Operator ID"),
        reason: qs("#pull_susp_reason").value.trim(),
      });
    } catch (err) {
      logTo("#response_body", `Pull suspension failed: ${err.message}`);
    }
  });

  qs("#form_pull_breakdown").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const machine = activeMachineOrThrow("#pull_break_machine_id");
      await submitJson(`/machines/${machine}/pull_breakdown`, {
        operator_id: positiveIntegerFromInputOrThrow("#pull_break_operator_id", "Operator ID"),
        reason: qs("#pull_break_reason").value.trim(),
      });
    } catch (err) {
      logTo("#response_body", `Pull breakdown failed: ${err.message}`);
    }
  });

  qs("#btn_ping").addEventListener("click", pingServer);
  qs("#btn_clear_updates").addEventListener("click", () => {
    qs("#updates_body").innerHTML = "";
  });
}

async function init() {
  wireTabs();
  wireAccordions();
  wireForms();
  await pingServer();
  await loadMachines();
  await loadMqttFeed();

  setInterval(async () => {
    await loadMachines();
    await loadMqttFeed();
    if (selectedMachine) {
      await loadMachineDetails(selectedMachine);
    }
  }, 3000);
}

init();
